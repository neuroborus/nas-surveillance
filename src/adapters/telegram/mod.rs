//! Hosted Telegram Bot API protocol, transport and control input adapter.
//!
//! Core policy owns authorization, delivery policy, and receipt reconciliation.

pub mod control;
pub mod runtime;
pub mod service;

use std::{
    collections::HashSet,
    fmt,
    fs::File,
    future::poll_fn,
    io::{self, Read, Seek, Take, Write},
    marker::PhantomData,
    net::{IpAddr, SocketAddr},
    pin::{Pin, pin},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use http_body::{Body as HttpBody, Frame, SizeHint};
use reqwest::blocking::{
    Client,
    multipart::{Form, Part},
};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, MapAccess, Visitor, value::MapAccessDeserializer},
};
use serde_json::{Value, json};
use tokio::{runtime::Runtime, sync::mpsc};

use crate::{
    config::{BotToken, Settings},
    delivery::{Dispatch, Operation, PayloadIo, PreparedReader},
    orchestrator::RouteId,
    storage::{DeliveryRoutePolicy, MediaStorage},
};

mod automatic;
mod verification;
pub use automatic::HostedDelivery;
use verification::PrivateChatVerification;
pub use verification::{DeliveryVerifier, PrivateChatProof, VerificationStatus};

const ORIGIN: &str = "https://api.telegram.org";
const MAX_POLL_SECONDS: u32 = 50;
const POLL_HEADROOM_SECONDS: u32 = 5;
const MAX_UPDATES: usize = 100;
const MAX_RESPONSE_BYTES: u64 = 1024 * 1024;
const GET_CHAT_TIMEOUT: Duration = Duration::from_secs(5);
const MENU_TIMEOUT: Duration = Duration::from_secs(5);
const PHOTO_MAX_BYTES: u64 = 10_000_000;
const UPLOAD_CHUNK_BYTES: usize = 64 * 1024;
const VIDEO_FILENAME: &str = "video.mp4";
const VIDEO_MIME: &str = "video/mp4";

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct ChatId(pub i64);

#[derive(Clone, Copy)]
struct ReplyTarget {
    chat: ChatId,
    message_id: i64,
}

impl ReplyTarget {
    fn parameters(self, destination: ChatId) -> Result<Value, Error> {
        if self.chat != destination || destination.0 <= 0 || self.message_id <= 0 {
            return Err(Error::Terminal(Failure::RequestSetup));
        }
        Ok(json!({
            "message_id": self.message_id,
            "allow_sending_without_reply": true,
        }))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct UserId(pub i64);

#[derive(Deserialize)]
pub struct User {
    pub id: UserId,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatKind {
    Private,
    Group,
    Supergroup,
    Channel,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
pub struct Chat {
    pub id: ChatId,
    #[serde(rename = "type")]
    pub kind: ChatKind,
}

#[derive(Deserialize)]
pub struct MessageEntity {
    #[serde(rename = "type")]
    pub kind: String,
    /// Offset in UTF-16 code units.
    pub offset: u32,
    /// Length in UTF-16 code units.
    pub length: u32,
}

#[derive(Deserialize)]
pub struct Message {
    pub message_id: i64,
    pub date: i64,
    #[serde(default, deserialize_with = "optional_object")]
    pub chat: Option<Chat>,
    #[serde(default, deserialize_with = "optional_object")]
    pub from: Option<User>,
    #[serde(default, deserialize_with = "optional_object")]
    pub sender_chat: Option<Chat>,
    pub text: Option<String>,
    #[serde(default, deserialize_with = "object_list")]
    pub entities: Vec<MessageEntity>,
}

#[derive(Deserialize)]
#[serde(try_from = "Object<WireCallback>")]
pub struct CallbackQuery {
    pub id: String,
    pub from: Option<User>,
    pub data: Option<String>,
    pub context: CallbackContext,
}

pub enum CallbackContext {
    Message(Message),
    Inaccessible { chat: Option<Chat>, message_id: i64 },
    Inline { inline_message_id: String },
    Missing,
}

#[derive(Deserialize)]
struct WireCallback {
    id: String,
    from: Option<Object<User>>,
    data: Option<String>,
    message: Option<Object<Message>>,
    inline_message_id: Option<String>,
}

impl TryFrom<Object<WireCallback>> for CallbackQuery {
    type Error = &'static str;

    fn try_from(value: Object<WireCallback>) -> Result<Self, Self::Error> {
        let value = value.into_inner();
        let context = match (
            value.message.map(Object::into_inner),
            value.inline_message_id,
        ) {
            (Some(message), None) if message.date == 0 => CallbackContext::Inaccessible {
                chat: message.chat,
                message_id: message.message_id,
            },
            (Some(message), None) if message.date > 0 => CallbackContext::Message(message),
            (None, Some(inline_message_id)) => CallbackContext::Inline { inline_message_id },
            (None, None) => CallbackContext::Missing,
            _ => return Err("invalid callback context"),
        };
        Ok(Self {
            id: value.id,
            from: value.from.map(Object::into_inner),
            data: value.data,
            context,
        })
    }
}

#[derive(Deserialize)]
#[serde(try_from = "Object<WireUpdate>")]
pub struct Update {
    pub update_id: i64,
    pub kind: UpdateKind,
}

impl Update {
    /// Call after processing or intentionally skipping this update.
    pub fn next_offset(&self) -> Result<i64, Error> {
        self.update_id
            .checked_add(1)
            .filter(|offset| *offset > 0)
            .ok_or(Error::Terminal(Failure::InvalidOffset))
    }
}

pub enum UpdateKind {
    Message(Message),
    CallbackQuery(CallbackQuery),
    Unsupported,
}

#[derive(Deserialize)]
struct WireUpdate {
    update_id: i64,
    message: Option<Object<Message>>,
    callback_query: Option<CallbackQuery>,
}

impl TryFrom<Object<WireUpdate>> for Update {
    type Error = &'static str;

    fn try_from(value: Object<WireUpdate>) -> Result<Self, Self::Error> {
        let value = value.into_inner();
        if value.update_id < 0 {
            return Err("invalid update ID");
        }
        let kind = match (value.message.map(Object::into_inner), value.callback_query) {
            (Some(message), None) if message.date > 0 => UpdateKind::Message(message),
            (None, Some(callback)) => UpdateKind::CallbackQuery(callback),
            (None, None) => UpdateKind::Unsupported,
            _ => return Err("invalid update payload"),
        };
        Ok(Self {
            update_id: value.update_id,
            kind,
        })
    }
}

#[derive(Serialize)]
pub struct InlineButton<'a> {
    pub text: &'a str,
    pub callback_data: &'a str,
}

#[derive(Default)]
pub struct VideoOptions<'a> {
    pub caption: Option<&'a str>,
    pub duration_seconds: Option<u32>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub supports_streaming: Option<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Receipt {
    pub chat_id: ChatId,
    pub message_id: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// Cancellation or expiry stopped the send before HTTP dispatch.
    NotStarted,
    RateLimited {
        retry_after: Duration,
    },
    /// A retry can be considered under caller policy.
    Retryable(Failure),
    Terminal(Failure),
    /// The caller must reconcile possible acceptance before repeating the operation.
    Ambiguous(Failure),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    RequestSetup,
    InvalidOffset,
    InvalidPollWait,
    InvalidPollLimit,
    InvalidLookupRoute,
    InvalidMedia,
    MediaSize,
    Connect,
    Exchange,
    Rejected,
    BotBlocked,
    /// Telegram accepted the send and has yet to assign a message ID.
    PendingMessage,
    InvalidResponse,
    ResponseTooLarge,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotStarted => write!(formatter, "Telegram send stopped before dispatch"),
            Self::RateLimited { retry_after } => {
                write!(
                    formatter,
                    "Telegram rate limit, retry after {} seconds",
                    retry_after.as_secs()
                )
            }
            Self::Retryable(failure) => {
                write!(formatter, "retryable Telegram failure ({failure:?})")
            }
            Self::Terminal(failure) => write!(formatter, "terminal Telegram failure ({failure:?})"),
            Self::Ambiguous(failure) => {
                write!(formatter, "ambiguous Telegram outcome ({failure:?})")
            }
        }
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
pub(crate) enum ManualDeliveryEvent {
    Attempt(std::sync::Weak<crate::service::ManualRead>),
    ProducerFinishing,
    JobFinished,
}

pub struct BotClient {
    http: Box<dyn Http>,
    send_http: SendHttp,
    delivery_policy: DeliveryRoutePolicy,
    control_chats: Vec<ChatId>,
    verification: PrivateChatVerification,
    video_max_bytes: u64,
    send_timeout: Duration,
    #[cfg(test)]
    pub(crate) manual_delivery_probe: Option<Box<dyn Fn(ManualDeliveryEvent) + Send + Sync>>,
    #[cfg(test)]
    pub(crate) notice_handoff_probe: Option<Box<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) poll_dispatch_probe: Option<Box<dyn Fn() + Send + Sync>>,
}

impl BotClient {
    /// Construct a reusable client after storage workspace recovery succeeds.
    pub fn new(token: &BotToken, settings: &Settings, store: &MediaStorage) -> Result<Self, Error> {
        if !store.transfer_spool().is_ready() {
            return Err(Error::Terminal(Failure::RequestSetup));
        }
        Self::bind(token, settings, store)
    }

    fn bind(token: &BotToken, settings: &Settings, store: &MediaStorage) -> Result<Self, Error> {
        let client = Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .referer(false)
            .no_proxy()
            // Avoid the HTTP backend's stale pooled-connection retry path.
            .pool_max_idle_per_host(0)
            .dns_resolver(Arc::new(HostedResolver::default()))
            .build()
            .map_err(|_| Error::Terminal(Failure::RequestSetup))?;
        let base = format!("{ORIGIN}/bot{}", token.expose());
        let send_http = SendHttp::new(base.clone(), HostedResolver::default())?;
        Ok(Self::with_http(
            Box::new(HostedHttp { client, base }),
            send_http,
            settings,
            store.delivery_route_policy(),
        ))
    }

    fn with_http(
        http: Box<dyn Http>,
        send_http: SendHttp,
        settings: &Settings,
        delivery_policy: DeliveryRoutePolicy,
    ) -> Self {
        let delivery = settings.delivery();
        let mut seen = HashSet::new();
        let control_chats = settings
            .control_origins()
            .iter()
            .filter(|&&(_, route)| seen.insert(route.0))
            .filter_map(|&(_, route)| private_chat_id(route))
            .collect();
        Self {
            http,
            send_http,
            delivery_policy,
            control_chats,
            verification: PrivateChatVerification::default(),
            video_max_bytes: delivery.video_max_bytes,
            send_timeout: Duration::from_secs(delivery.attempt_timeout_seconds.into()),
            #[cfg(test)]
            manual_delivery_probe: None,
            #[cfg(test)]
            notice_handoff_probe: None,
            #[cfg(test)]
            poll_dispatch_probe: None,
        }
    }

    /// Verify one configured delivery route with a single hosted lookup.
    pub fn get_chat(&self, route: RouteId) -> Result<PrivateChatProof, Error> {
        self.lookup_chat(route, |body| {
            self.call(Method::GetChat, RequestBody::Json(body), GET_CHAT_TIMEOUT)
        })
    }

    fn get_chat_cancellable(
        &self,
        route: RouteId,
        stopping: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<PrivateChatProof, Error> {
        let operation = Operation::watching(Instant::now() + GET_CHAT_TIMEOUT, stopping);
        self.lookup_chat(route, |body| {
            match self.json_cancellable(Method::GetChat, &body, &operation) {
                // A deadline before dispatch has the same retry policy as a
                // deadline during a lookup. Shutdown and revocation discard it.
                Err(Error::NotStarted) => Err(Error::Retryable(Failure::Exchange)),
                result => result,
            }
        })
    }

    fn lookup_chat(
        &self,
        route: RouteId,
        call: impl FnOnce(Value) -> Result<Object<ChatFullInfo>, Error>,
    ) -> Result<PrivateChatProof, Error> {
        let chat_id = private_chat_id(route)
            .filter(|_| self.delivery_policy.allows(route))
            .ok_or(Error::Terminal(Failure::InvalidLookupRoute))?;
        call(json!({ "chat_id": chat_id }))?
            .into_inner()
            .require_private(chat_id)?;
        if !self.delivery_policy.allows(route) {
            return Err(Error::Terminal(Failure::InvalidLookupRoute));
        }
        Ok(self.verification.proof(route))
    }

    fn configure_command_menus(&self, stopping: impl Fn() -> bool + Clone + Send + Sync + 'static) {
        let commands = control::COMMANDS
            .map(|command| json!({ "command": command.name, "description": command.description }));
        for &chat_id in &self.control_chats {
            if stopping() {
                break;
            }
            let result = self.configure_command_menu(chat_id, &commands, stopping.clone());
            if stopping() {
                break;
            }
            if let Err(error) = result {
                let _ = writeln!(
                    io::stderr().lock(),
                    "Telegram private command menu setup failed: {error}"
                );
                if matches!(error, Error::RateLimited { .. }) {
                    break;
                }
            }
        }
    }

    fn configure_command_menu(
        &self,
        chat_id: ChatId,
        commands: &[Value],
        stopping: impl Fn() -> bool + Clone + Send + Sync + 'static,
    ) -> Result<(), Error> {
        let lookup = Operation::watching(Instant::now() + GET_CHAT_TIMEOUT, stopping.clone());
        self.json_cancellable::<Object<ChatFullInfo>>(
            Method::GetChat,
            &json!({ "chat_id": chat_id }),
            &lookup,
        )?
        .into_inner()
        .require_private(chat_id)?;

        let registration = Operation::watching(Instant::now() + MENU_TIMEOUT, stopping);
        let registered: bool = self.json_cancellable(
            Method::SetMyCommands,
            &json!({
                "scope": { "type": "chat", "chat_id": chat_id },
                "commands": commands,
            }),
            &registration,
        )?;
        if registered {
            Ok(())
        } else {
            Err(Error::Ambiguous(Failure::InvalidResponse))
        }
    }

    /// Poll at the next unacknowledged offset with a wait of 0–50 seconds and
    /// a batch limit of 1–100. After a response exceeds the byte cap, retry at
    /// the same offset with a smaller limit.
    pub fn get_updates(
        &self,
        offset: i64,
        wait_seconds: u32,
        limit: usize,
    ) -> Result<Vec<Update>, Error> {
        self.poll_updates(offset, wait_seconds, limit, |method, body, timeout| {
            self.call(method, RequestBody::Json(body), timeout)
        })
    }

    fn get_updates_cancellable(
        &self,
        offset: i64,
        wait_seconds: u32,
        limit: usize,
        stopping: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<Vec<Update>, Error> {
        self.poll_updates(offset, wait_seconds, limit, |method, body, timeout| {
            let operation = Operation::watching(Instant::now() + timeout, stopping);
            self.json_cancellable(method, &body, &operation)
        })
    }

    fn poll_updates(
        &self,
        offset: i64,
        wait_seconds: u32,
        limit: usize,
        call: impl FnOnce(Method, Value, Duration) -> Result<Vec<Update>, Error>,
    ) -> Result<Vec<Update>, Error> {
        if offset < 0 {
            return Err(Error::Terminal(Failure::InvalidOffset));
        }
        if wait_seconds > MAX_POLL_SECONDS {
            return Err(Error::Terminal(Failure::InvalidPollWait));
        }
        if !(1..=MAX_UPDATES).contains(&limit) {
            return Err(Error::Terminal(Failure::InvalidPollLimit));
        }
        let updates = call(
            Method::GetUpdates,
            json!({
                "offset": offset,
                "limit": limit,
                "timeout": wait_seconds,
                "allowed_updates": ["message", "callback_query"],
            }),
            Duration::from_secs(u64::from(wait_seconds + POLL_HEADROOM_SECONDS)),
        )?;
        if updates.len() > limit {
            return Err(Error::Retryable(Failure::InvalidResponse));
        }
        Ok(updates)
    }

    pub fn answer_callback_query(&self, callback_query_id: &str) -> Result<(), Error> {
        Self::answer_callback(callback_query_id, |method, body| {
            self.call(method, RequestBody::Json(body), self.send_timeout)
        })
    }

    async fn send_typing(&self, chat: ChatId, operation: &Operation) -> Result<(), Error> {
        let sent: bool = self
            .send_http
            .call(Method::SendChatAction, operation, |request| {
                request.json(&json!({"chat_id": chat, "action": "typing"}))
            })
            .await?;
        if sent {
            Ok(())
        } else {
            Err(Method::SendChatAction.unconfirmed(Failure::InvalidResponse))
        }
    }

    fn answer_callback_cancellable(
        &self,
        callback_query_id: &str,
        operation: &Operation,
    ) -> Result<(), Error> {
        Self::answer_callback(callback_query_id, |method, body| {
            self.json_cancellable(method, &body, operation)
        })
    }

    fn answer_callback(
        callback_query_id: &str,
        call: impl FnOnce(Method, Value) -> Result<bool, Error>,
    ) -> Result<(), Error> {
        if call(
            Method::AnswerCallbackQuery,
            json!({ "callback_query_id": callback_query_id }),
        )? {
            Ok(())
        } else {
            Err(Error::Ambiguous(Failure::InvalidResponse))
        }
    }

    pub fn send_message(
        &self,
        chat_id: ChatId,
        text: &str,
        buttons: &[&[InlineButton<'_>]],
    ) -> Result<Receipt, Error> {
        let body = message_body(chat_id, text, buttons);
        self.send_to(Method::SendMessage, chat_id, RequestBody::Json(body))
    }

    /// Upload an opened, readable JPEG file with stable contents and exclusive
    /// access to its cursor until return.
    pub fn send_photo(
        &self,
        chat_id: ChatId,
        file: File,
        caption: Option<&str>,
    ) -> Result<Receipt, Error> {
        let part = media_part(file, PHOTO_MAX_BYTES, "photo.jpg", "image/jpeg")?;
        let form = media_form(chat_id, caption).part("photo", part);
        self.send_to(Method::SendPhoto, chat_id, RequestBody::Multipart(form))
    }

    /// Upload an opened, readable MPEG-4 file with stable contents and exclusive
    /// access to its cursor until return.
    pub fn send_video(
        &self,
        chat_id: ChatId,
        file: File,
        options: VideoOptions<'_>,
    ) -> Result<Receipt, Error> {
        let part = media_part(file, self.video_max_bytes, VIDEO_FILENAME, VIDEO_MIME)?;
        let mut form = Form::new();
        for (name, value) in video_fields(chat_id, options) {
            form = form.text(name, value);
        }
        self.send_to(
            Method::SendVideo,
            chat_id,
            RequestBody::Multipart(form.part("video", part)),
        )
    }

    /// Send text within the caller's existing attempt deadline.
    pub fn send_message_cancellable(
        &self,
        chat_id: ChatId,
        text: &str,
        buttons: &[&[InlineButton<'_>]],
        operation: &Operation,
    ) -> Result<Receipt, Error> {
        self.send_message_body(chat_id, message_body(chat_id, text, buttons), operation)
    }

    fn send_html_message(
        &self,
        chat_id: ChatId,
        text: &str,
        buttons: &[&[InlineButton<'_>]],
        reply: Option<ReplyTarget>,
        operation: &Operation,
    ) -> Result<Receipt, Error> {
        if text.is_empty() || text.len() > MAX_HTML_TEXT_BYTES {
            return Err(Error::Terminal(Failure::RequestSetup));
        }
        let mut body = message_body(chat_id, text, buttons);
        body["parse_mode"] = json!("HTML");
        if let Some(target) = reply {
            body["reply_parameters"] = target.parameters(chat_id)?;
        }
        self.send_message_body(chat_id, body, operation)
    }

    fn send_message_body(
        &self,
        chat_id: ChatId,
        body: Value,
        operation: &Operation,
    ) -> Result<Receipt, Error> {
        receipt(
            chat_id,
            self.json_cancellable(Method::SendMessage, &body, operation)?,
        )
    }

    fn json_cancellable<T: DeserializeOwned>(
        &self,
        method: Method,
        body: &Value,
        operation: &Operation,
    ) -> Result<T, Error> {
        check_before_send(operation)?;
        let runtime = send_runtime()?;
        let outcome = runtime.block_on(
            self.send_http
                .call(method, operation, |request| request.json(body)),
        );
        drop(runtime);
        outcome.and_then(|result| {
            operation
                .check()
                .map_err(|_| method.unconfirmed(Failure::Exchange))?;
            Ok(result)
        })
    }

    /// Stream one verified dispatch under its scheduler operation. The caller
    /// retains ownership of the dispatch and its source lease.
    pub fn send_video_cancellable<P: PayloadIo + Send>(
        &self,
        dispatch: &mut Dispatch<PreparedReader<P>>,
        options: VideoOptions<'_>,
        operation: &Operation,
    ) -> Result<Receipt, Error> {
        self.send_dispatched_video(dispatch, StreamMedia::Video(options), operation)
    }

    fn send_dispatched_video<P: PayloadIo + Send>(
        &self,
        dispatch: &mut Dispatch<PreparedReader<P>>,
        media: StreamMedia<'_>,
        operation: &Operation,
    ) -> Result<Receipt, Error> {
        let chat_id = ChatId(
            i64::try_from(dispatch.route().0)
                .map_err(|_| Error::Terminal(Failure::RequestSetup))?,
        );
        self.send_media_stream(
            chat_id,
            None,
            dispatch.byte_len(),
            media,
            operation,
            |read_operation| {
                dispatch.bind_send_reader(read_operation);
                dispatch
            },
        )
    }

    fn send_media_stream<R: Read + Send>(
        &self,
        chat_id: ChatId,
        reply: Option<ReplyTarget>,
        bytes: u64,
        media: StreamMedia<'_>,
        operation: &Operation,
        bind_reader: impl FnOnce(Arc<Operation>) -> R,
    ) -> Result<Receipt, Error> {
        check_before_send(operation)?;
        let html = matches!(
            &media,
            StreamMedia::Photo(Some(_)) | StreamMedia::HtmlVideo(_)
        );
        let (method, field, filename, mime, max_bytes, mut fields) = match media {
            StreamMedia::Photo(caption) => (
                Method::SendPhoto,
                "photo",
                "photo.jpg",
                "image/jpeg",
                PHOTO_MAX_BYTES,
                caption_fields(chat_id, caption),
            ),
            StreamMedia::Video(options) | StreamMedia::HtmlVideo(options) => (
                Method::SendVideo,
                "video",
                VIDEO_FILENAME,
                VIDEO_MIME,
                self.video_max_bytes,
                video_fields(chat_id, options),
            ),
        };
        if html {
            // Count the complete HTML source against a conservative byte budget.
            if !fields.iter().any(|(name, value)| {
                *name == "caption" && !value.is_empty() && value.len() <= MAX_HTML_CAPTION_BYTES
            }) {
                return Err(Error::Terminal(Failure::RequestSetup));
            }
            fields.push(("parse_mode", "HTML".to_owned()));
        }
        if let Some(target) = reply {
            fields.push(("reply_parameters", target.parameters(chat_id)?.to_string()));
        }
        if bytes == 0 || bytes > max_bytes {
            return Err(Error::Terminal(Failure::MediaSize));
        }
        let (sender, receiver) = mpsc::channel(1);
        let drained = Arc::new(AtomicBool::new(false));
        let body = UploadBody {
            receiver,
            remaining: bytes,
            drained: drained.clone(),
        };
        let part = reqwest::multipart::Part::stream_with_length(reqwest::Body::wrap(body), bytes)
            .file_name(filename)
            .mime_str(mime)
            .map_err(|_| Error::Terminal(Failure::RequestSetup))?;
        let mut form = reqwest::multipart::Form::new();
        for (name, value) in fields {
            form = form.text(name, value);
        }
        let form = form.part(field, part);
        let runtime = send_runtime()?;
        let read_operation = operation.send_reader_operation();
        let reader = bind_reader(read_operation.clone());
        thread::scope(|scope| {
            check_before_send(operation)?;
            thread::Builder::new()
                .spawn_scoped(scope, || {
                    produce_upload(reader, bytes, sender, &read_operation);
                    #[cfg(test)]
                    if let Some(probe) = &self.manual_delivery_probe {
                        probe(ManualDeliveryEvent::ProducerFinishing);
                    }
                })
                .map_err(|_| Error::Terminal(Failure::RequestSetup))?;
            let outcome = runtime
                .block_on(
                    self.send_http
                        .call(method, operation, |request| request.multipart(form)),
                )
                .and_then(|result| receipt(chat_id, result));
            read_operation.cancel();
            // Drop the HTTP connection tasks as well as the request future.
            // This closes the body receiver before the scope joins the producer.
            drop(runtime);
            outcome
        })
        .and_then(|receipt| {
            if operation.is_cancelled() || !drained.load(Ordering::Acquire) {
                Err(method.unconfirmed(Failure::Exchange))
            } else {
                Ok(receipt)
            }
        })
    }

    fn send_to(
        &self,
        method: Method,
        chat_id: ChatId,
        body: RequestBody,
    ) -> Result<Receipt, Error> {
        receipt(chat_id, self.call(method, body, self.send_timeout)?)
    }

    fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        body: RequestBody,
        timeout: Duration,
    ) -> Result<T, Error> {
        let response = self
            .http
            .post(method, body, timeout)
            .map_err(|failure| method.exchange_error(failure))?;
        let mut bytes = Vec::new();
        response
            .body
            .take(MAX_RESPONSE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| method.unconfirmed(Failure::Exchange))?;
        if bytes.len() as u64 > MAX_RESPONSE_BYTES {
            return Err(method.unconfirmed(Failure::ResponseTooLarge));
        }
        decode_response(method, response.status, &bytes)
    }
}

const MAX_HTML_TEXT_BYTES: usize = 4096;
const MAX_HTML_CAPTION_BYTES: usize = 1024;

enum StreamMedia<'a> {
    Photo(Option<&'a str>),
    Video(VideoOptions<'a>),
    HtmlVideo(VideoOptions<'a>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Method {
    GetChat,
    SetMyCommands,
    GetUpdates,
    AnswerCallbackQuery,
    SendChatAction,
    SendMessage,
    SendPhoto,
    SendVideo,
}

impl Method {
    fn name(self) -> &'static str {
        match self {
            Self::GetChat => "getChat",
            Self::SetMyCommands => "setMyCommands",
            Self::GetUpdates => "getUpdates",
            Self::AnswerCallbackQuery => "answerCallbackQuery",
            Self::SendChatAction => "sendChatAction",
            Self::SendMessage => "sendMessage",
            Self::SendPhoto => "sendPhoto",
            Self::SendVideo => "sendVideo",
        }
    }

    fn unconfirmed(self, failure: Failure) -> Error {
        match (self, failure) {
            (Self::GetUpdates, _) | (Self::GetChat, Failure::Exchange | Failure::Rejected) => {
                Error::Retryable(failure)
            }
            (Self::GetChat, _) => Error::Terminal(failure),
            _ => Error::Ambiguous(failure),
        }
    }

    fn exchange_error(self, failure: Failure) -> Error {
        match failure {
            Failure::RequestSetup => Error::Terminal(failure),
            Failure::Connect => Error::Retryable(failure),
            _ => self.unconfirmed(failure),
        }
    }
}

enum RequestBody {
    Json(Value),
    Multipart(Form),
}

struct HttpResponse {
    status: u16,
    body: Box<dyn Read>,
}

trait Http: Send + Sync {
    fn post(
        &self,
        method: Method,
        body: RequestBody,
        timeout: Duration,
    ) -> Result<HttpResponse, Failure>;
}

struct HostedHttp {
    client: Client,
    base: String,
}

impl Http for HostedHttp {
    fn post(
        &self,
        method: Method,
        body: RequestBody,
        timeout: Duration,
    ) -> Result<HttpResponse, Failure> {
        let request = self
            .client
            .post(format!("{}/{}", self.base, method.name()))
            .timeout(timeout);
        let request = match body {
            RequestBody::Json(body) => request.json(&body),
            RequestBody::Multipart(form) => request.multipart(form),
        }
        .build()
        .map_err(|_| Failure::RequestSetup)?;
        let response = self.client.execute(request).map_err(|error| {
            if error.is_connect() {
                Failure::Connect
            } else {
                Failure::Exchange
            }
        })?;
        Ok(HttpResponse {
            status: response.status().as_u16(),
            body: Box::new(response),
        })
    }
}

struct SendHttp {
    client: reqwest::Client,
    base: String,
    #[cfg(test)]
    exchange: Option<Box<TestExchange>>,
}

#[cfg(test)]
type TestExchange = dyn Fn(
        reqwest::Request,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<reqwest::Response, Failure>>>>
    + Send
    + Sync;

#[cfg(test)]
#[derive(Clone)]
struct TestLookup {
    command: fn() -> Command,
    spawned: std::sync::mpsc::Sender<u32>,
}

impl SendHttp {
    fn new(base: String, resolver: HostedResolver) -> Result<Self, Error> {
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .referer(false)
            .no_proxy()
            .pool_max_idle_per_host(0)
            .dns_resolver(resolver)
            .build()
            .map_err(|_| Error::Terminal(Failure::RequestSetup))?;
        Ok(Self {
            client,
            base,
            #[cfg(test)]
            exchange: None,
        })
    }

    async fn execute(&self, request: reqwest::Request) -> Result<reqwest::Response, Failure> {
        #[cfg(test)]
        if let Some(exchange) = &self.exchange {
            return exchange(request).await;
        }
        self.client.execute(request).await.map_err(|error| {
            if error.is_connect() {
                Failure::Connect
            } else {
                Failure::Exchange
            }
        })
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        operation: &Operation,
        configure: impl FnOnce(reqwest::RequestBuilder) -> reqwest::RequestBuilder,
    ) -> Result<T, Error> {
        // Pooling is disabled, so the connector resolves on this exchange's
        // task before it can send anything to the fixed hostname.
        let resolved = Arc::new(AtomicBool::new(false));
        let request = configure(self.client.post(format!("{}/{}", self.base, method.name())))
            .timeout(
                operation
                    .deadline()
                    .saturating_duration_since(Instant::now()),
            )
            .build()
            .map_err(|_| Error::Terminal(Failure::RequestSetup))?;
        check_before_send(operation)?;
        let mut cancelled = pin!(operation.cancelled());
        let mut exchange = pin!(async {
            #[cfg(test)]
            if self.exchange.is_some() {
                resolved.store(true, Ordering::Release);
            }
            let mut response = HOST_RESOLVED
                .scope(resolved.clone(), self.execute(request))
                .await
                .map_err(|failure| method.exchange_error(failure))?;
            let status = response.status().as_u16();
            let mut bytes = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| method.unconfirmed(Failure::Exchange))?
            {
                if chunk.len() > MAX_RESPONSE_BYTES as usize - bytes.len() {
                    return Err(method.unconfirmed(Failure::ResponseTooLarge));
                }
                bytes.extend_from_slice(&chunk);
            }
            decode_response(method, status, &bytes)
        });
        let interrupted = || {
            if resolved.load(Ordering::Acquire) {
                method.unconfirmed(Failure::Exchange)
            } else {
                Error::NotStarted
            }
        };
        poll_fn(|cx| {
            if cancelled.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(interrupted()));
            }
            match exchange.as_mut().poll(cx) {
                Poll::Ready(_) if operation.is_cancelled() => Poll::Ready(Err(interrupted())),
                result => result,
            }
        })
        .await
    }
}

tokio::task_local! {
    static HOST_RESOLVED: Arc<AtomicBool>;
}

#[derive(Default)]
struct HostedResolver {
    #[cfg(test)]
    lookup: Option<TestLookup>,
}

impl reqwest::dns::Resolve for HostedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let mut command = Command::new("getent");
        command.args(["ahosts", name.as_str()]);
        let resolved = HOST_RESOLVED.try_with(Arc::clone).ok();
        #[cfg(test)]
        let lookup = self.lookup.clone();
        Box::pin(async move {
            #[cfg(test)]
            if let Some(lookup) = &lookup {
                command = (lookup.command)();
            }
            // System NSS can block inside getaddrinfo. Run it in an owned
            // process so dropping the exchange can stop and reap the lookup.
            let mut child = LookupChild(
                command
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .spawn()?,
            );
            #[cfg(test)]
            if let Some(lookup) = &lookup {
                lookup.spawned.send(child.0.id()).unwrap();
            }
            let stdout = child.0.stdout.take().unwrap();
            let pipe = tokio::net::unix::pipe::Receiver::from_owned_fd(stdout.into())?;
            let mut output = Vec::new();
            let mut buffer = [0; 1024];
            loop {
                let count = pipe
                    .readable()
                    .await
                    .and_then(|()| pipe.try_read(&mut buffer));
                match count {
                    Ok(0) => break,
                    Ok(count) if output.len() + count <= 16 * 1024 => {
                        output.extend_from_slice(&buffer[..count]);
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                    Ok(_) => return Err(io::Error::from(io::ErrorKind::InvalidData).into()),
                    Err(error) => return Err(error.into()),
                }
            }
            let status = loop {
                if let Some(status) = child.0.try_wait()? {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            let mut addresses = Vec::new();
            if status.success() {
                for line in std::str::from_utf8(&output)?.lines() {
                    if let Some(ip) = line
                        .split_whitespace()
                        .next()
                        .and_then(|field| field.parse::<IpAddr>().ok())
                    {
                        let address = SocketAddr::new(ip, 0);
                        if !addresses.contains(&address) {
                            addresses.push(address);
                        }
                    }
                }
            }
            if addresses.is_empty() {
                return Err(io::Error::from(io::ErrorKind::NotFound).into());
            }
            if let Some(resolved) = resolved {
                resolved.store(true, Ordering::Release);
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

struct LookupChild(Child);

impl Drop for LookupChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn check_before_send(operation: &Operation) -> Result<(), Error> {
    operation.check().map_err(|_| Error::NotStarted)
}

fn send_runtime() -> Result<Runtime, Error> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Error::Terminal(Failure::RequestSetup))
}

struct UploadBody {
    receiver: mpsc::Receiver<io::Result<Bytes>>,
    remaining: u64,
    drained: Arc<AtomicBool>,
}

impl HttpBody for UploadBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        if self.remaining == 0 {
            return Poll::Ready(None);
        }
        let item = std::task::ready!(self.receiver.poll_recv(cx));
        let frame = match item {
            Some(Ok(chunk)) => {
                self.remaining -= chunk.len() as u64;
                if self.remaining == 0 {
                    self.drained.store(true, Ordering::Release);
                }
                Ok(Frame::data(chunk))
            }
            item => {
                self.remaining = 0;
                Err(item
                    .and_then(Result::err)
                    .unwrap_or_else(|| io::ErrorKind::UnexpectedEof.into()))
            }
        };
        Poll::Ready(Some(frame))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining)
    }
}

fn produce_upload(
    mut reader: impl Read,
    mut remaining: u64,
    sender: mpsc::Sender<io::Result<Bytes>>,
    operation: &Operation,
) {
    while remaining > 0 && !sender.is_closed() && !operation.is_cancelled() {
        let mut chunk = vec![0; remaining.min(UPLOAD_CHUNK_BYTES as u64) as usize];
        let result = match reader.read(&mut chunk) {
            Ok(0) => Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(count) => {
                chunk.truncate(count);
                remaining -= count as u64;
                Ok(Bytes::from(chunk))
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => Err(error),
        };
        let failed = result.is_err();
        if sender.blocking_send(result).is_err() || failed {
            break;
        }
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    ok: bool,
    result: Option<T>,
    error_code: Option<u16>,
    parameters: Option<Object<ResponseParameters>>,
    description: Option<String>,
}

#[derive(Deserialize)]
struct ResponseParameters {
    retry_after: Option<u32>,
}

// Named Bot API objects must not decode from positional JSON arrays.
struct Object<T>(T);

impl<T> Object<T> {
    fn into_inner(self) -> T {
        self.0
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
            type Value = Object<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a Bot API object")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }

        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

fn optional_object<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Object<T>>::deserialize(deserializer)?.map(Object::into_inner))
}

fn object_list<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Vec::<Object<T>>::deserialize(deserializer)?
        .into_iter()
        .map(Object::into_inner)
        .collect())
}

fn decode_response<T: DeserializeOwned>(
    method: Method,
    status: u16,
    bytes: &[u8],
) -> Result<T, Error> {
    let invalid = || method.unconfirmed(Failure::InvalidResponse);
    let envelope: Object<Envelope<T>> = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let envelope = envelope.into_inner();
    if envelope.ok
        && (200..300).contains(&status)
        && envelope.error_code.is_none()
        && envelope.parameters.is_none()
    {
        return envelope.result.ok_or_else(invalid);
    }
    if !envelope.ok && envelope.result.is_none() && envelope.error_code == Some(status) {
        match status {
            429 => {
                let seconds = envelope
                    .parameters
                    .and_then(|parameters| parameters.into_inner().retry_after)
                    .filter(|&seconds| seconds > 0)
                    .ok_or_else(invalid)?;
                return Err(Error::RateLimited {
                    retry_after: Duration::from_secs(seconds.into()),
                });
            }
            403 if matches!(
                method,
                Method::GetChat | Method::SendMessage | Method::SendVideo
            ) && envelope.parameters.is_none()
                && envelope.description.as_deref()
                    == Some("Forbidden: bot was blocked by the user") =>
            {
                return Err(Error::Terminal(Failure::BotBlocked));
            }
            408 | 500..=599 => return Err(method.unconfirmed(Failure::Rejected)),
            400..=499 => return Err(Error::Terminal(Failure::Rejected)),
            _ => {}
        }
    }
    Err(invalid())
}

#[derive(Deserialize)]
struct ChatFullInfo {
    id: ChatId,
    #[serde(rename = "type")]
    kind: String,
}

impl ChatFullInfo {
    fn require_private(self, chat_id: ChatId) -> Result<(), Error> {
        if self.id == chat_id && self.kind == "private" {
            Ok(())
        } else {
            Err(Error::Terminal(Failure::Rejected))
        }
    }
}

#[derive(Deserialize)]
struct SentMessage {
    chat: Object<SentChat>,
    message_id: i64,
}

#[derive(Deserialize)]
struct SentChat {
    id: ChatId,
}

fn private_chat_id(route: RouteId) -> Option<ChatId> {
    i64::try_from(route.0).ok().filter(|&id| id > 0).map(ChatId)
}

fn receipt(chat_id: ChatId, result: Object<SentMessage>) -> Result<Receipt, Error> {
    let result = result.into_inner();
    if result.chat.into_inner().id != chat_id || result.message_id < 0 {
        return Err(Error::Ambiguous(Failure::InvalidResponse));
    }
    if result.message_id == 0 {
        return Err(Error::Ambiguous(Failure::PendingMessage));
    }
    Ok(Receipt {
        chat_id,
        message_id: result.message_id,
    })
}

fn message_body(chat_id: ChatId, text: &str, buttons: &[&[InlineButton<'_>]]) -> Value {
    let mut body = json!({ "chat_id": chat_id, "text": text });
    if !buttons.is_empty() {
        body["reply_markup"] = json!({ "inline_keyboard": buttons });
    }
    body
}

fn caption_fields(chat_id: ChatId, caption: Option<&str>) -> Vec<(&'static str, String)> {
    let mut fields = vec![("chat_id", chat_id.0.to_string())];
    if let Some(caption) = caption {
        fields.push(("caption", caption.to_owned()));
    }
    fields
}

fn video_fields(chat_id: ChatId, options: VideoOptions<'_>) -> Vec<(&'static str, String)> {
    let mut fields = caption_fields(chat_id, options.caption);
    for (field, value) in [
        ("duration", options.duration_seconds),
        ("width", options.width),
        ("height", options.height),
    ] {
        if let Some(value) = value {
            fields.push((field, value.to_string()));
        }
    }
    if let Some(streaming) = options.supports_streaming {
        fields.push(("supports_streaming", streaming.to_string()));
    }
    fields
}

fn media_form(chat_id: ChatId, caption: Option<&str>) -> Form {
    let form = Form::new().text("chat_id", chat_id.0.to_string());
    match caption {
        Some(caption) => form.text("caption", caption.to_owned()),
        None => form,
    }
}

fn media_part(
    mut file: File,
    max_bytes: u64,
    name: &'static str,
    mime: &str,
) -> Result<Part, Error> {
    let invalid = |_| Error::Terminal(Failure::InvalidMedia);
    let metadata = file.metadata().map_err(invalid)?;
    if !metadata.is_file() {
        return Err(Error::Terminal(Failure::InvalidMedia));
    }
    let bytes = metadata.len();
    if bytes == 0 || bytes > max_bytes {
        return Err(Error::Terminal(Failure::MediaSize));
    }
    file.rewind().map_err(invalid)?;
    Part::reader_with_length(ExactFile(file.take(bytes)), bytes)
        .file_name(name)
        .mime_str(mime)
        .map_err(|_| Error::Terminal(Failure::RequestSetup))
}

struct ExactFile(Take<File>);

impl Read for ExactFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let count = self.0.read(buf)?;
        if count == 0 && !buf.is_empty() && self.0.limit() > 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        Ok(count)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    mod automatic_delivery;
    mod verification;

    use std::{
        fs::{self, OpenOptions},
        io::{Cursor, Write},
        os::unix::fs::FileExt,
        path::PathBuf,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use super::control::{PollSession, Step};
    use super::*;

    const CHAT: ChatId = ChatId(2001);
    const LOOKUP_ROUTE: RouteId = RouteId(2001);
    const ACK: &str = r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2001}}}"#;

    struct FakeHttp<F> {
        calls: Arc<AtomicUsize>,
        handle: F,
    }

    impl<F> Http for FakeHttp<F>
    where
        F: Fn(Method, RequestBody, Duration) -> Result<HttpResponse, Failure> + Send + Sync,
    {
        fn post(
            &self,
            method: Method,
            body: RequestBody,
            timeout: Duration,
        ) -> Result<HttpResponse, Failure> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            (self.handle)(method, body, timeout)
        }
    }

    fn mock<F>(handle: F) -> (BotClient, Arc<AtomicUsize>)
    where
        F: Fn(Method, RequestBody, Duration) -> Result<HttpResponse, Failure>
            + Send
            + Sync
            + 'static,
    {
        let input = include_str!("../../../config.example.toml")
            .replace("control = []", "control = [{ actor = 1001, route = 2002 }]")
            .replace("delivery_routes = []", "delivery_routes = [2001]");
        let settings = Settings::parse(&input).unwrap();
        mock_with_settings(&settings, handle)
    }

    pub(super) fn mock_with_settings<F>(
        settings: &Settings,
        handle: F,
    ) -> (BotClient, Arc<AtomicUsize>)
    where
        F: Fn(Method, RequestBody, Duration) -> Result<HttpResponse, Failure>
            + Send
            + Sync
            + 'static,
    {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = BotClient::with_http(
            Box::new(FakeHttp {
                calls: calls.clone(),
                handle,
            }),
            SendHttp::new(format!("{ORIGIN}/botsynthetic"), HostedResolver::default()).unwrap(),
            settings,
            DeliveryRoutePolicy::new(settings.delivery_routes()),
        );
        (client, calls)
    }

    pub(crate) fn lookup_client(settings: &Settings) -> BotClient {
        mock_with_settings(settings, private_lookup).0
    }

    pub(crate) fn polling_client(
        settings: &Settings,
        batches: Vec<Vec<Value>>,
        delivery_route: RouteId,
    ) -> BotClient {
        let batches = Mutex::new(batches.into_iter());
        mock_with_settings(settings, move |method, body, timeout| match method {
            Method::GetChat => {
                let RequestBody::Json(ref request) = body else {
                    panic!("expected numeric lookup request");
                };
                assert_eq!(request["chat_id"], delivery_route.0);
                private_lookup(method, body, timeout)
            }
            Method::GetUpdates => {
                let updates = batches.lock().unwrap().next().expect("expected poll batch");
                Ok(HttpResponse {
                    status: 200,
                    body: Box::new(Cursor::new(
                        json!({"ok": true, "result": updates})
                            .to_string()
                            .into_bytes(),
                    )),
                })
            }
            _ => panic!("unexpected blocking dispatch"),
        })
        .0
    }

    pub(crate) fn start_test_verifier(client: &Arc<BotClient>) -> DeliveryVerifier {
        DeliveryVerifier::start_inner(Arc::clone(client), None, None).unwrap()
    }

    #[derive(Clone)]
    pub(crate) struct TestClock {
        base: Instant,
        elapsed: Arc<std::sync::atomic::AtomicU64>,
    }

    impl TestClock {
        pub(crate) fn install(client: &mut BotClient) -> Self {
            let clock = Self {
                base: Instant::now(),
                elapsed: Arc::default(),
            };
            let now = clock.clone();
            client.verification = PrivateChatVerification::with_clock(move || now.now());
            clock
        }

        fn now(&self) -> Instant {
            self.base + Duration::from_millis(self.elapsed.load(Ordering::Acquire))
        }

        pub(crate) fn advance_to(&self, client: &BotClient, elapsed: Duration) {
            self.elapsed
                .store(elapsed.as_millis().try_into().unwrap(), Ordering::Release);
            client.verification.wake_clock();
        }
    }

    pub(crate) fn set_verifier_clock(
        client: &mut BotClient,
        clock: impl Fn() -> Instant + Send + Sync + 'static,
    ) {
        client.verification = PrivateChatVerification::with_clock(clock);
    }

    pub(crate) fn verifier_panic_trigger(client: &mut BotClient) -> impl FnOnce() + use<> {
        let trigger = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail = trigger.clone();
        let verification = PrivateChatVerification::with_clock(move || {
            assert!(
                thread::current().name() != Some("telegram-verification")
                    || !fail.load(Ordering::Acquire),
                "injected verifier failure"
            );
            Instant::now()
        });
        client.verification = verification.clone();
        move || {
            trigger.store(true, Ordering::Release);
            verification.wake_clock();
        }
    }

    pub(crate) fn wait_for_lookup_completion(client: &BotClient) {
        let deadline = Instant::now() + Duration::from_secs(3);
        while client.verification.lookup_pending() {
            assert!(
                Instant::now() < deadline,
                "lookup completion was not applied"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    pub(crate) fn wait_for_proof(verifier: &DeliveryVerifier, route: RouteId) {
        wait_for_status(verifier, route, |status| status.expires_at.is_some());
    }

    fn wait_for_status(
        verifier: &DeliveryVerifier,
        route: RouteId,
        condition: impl Fn(VerificationStatus) -> bool,
    ) -> VerificationStatus {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(status) = verifier.status(route).filter(|&status| condition(status)) {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "expected verification status was not reached"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    pub(crate) struct LookupRequest {
        pub(crate) route: RouteId,
        reply: std::sync::mpsc::Sender<Result<(u16, Vec<u8>), Failure>>,
    }

    impl LookupRequest {
        pub(crate) fn accept(self) {
            let body = json!({"ok": true, "result": {"id": self.route.0, "type": "private"}});
            self.respond(200, body.to_string().into_bytes());
        }

        fn respond(self, status: u16, body: impl Into<Vec<u8>>) {
            self.reply.send(Ok((status, body.into()))).unwrap();
        }
    }

    pub(crate) fn scripted_lookup(
        settings: &Settings,
    ) -> (BotClient, std::sync::mpsc::Receiver<LookupRequest>) {
        let (requests, receive) = std::sync::mpsc::channel::<LookupRequest>();
        let (client, _) = mock_with_settings(settings, move |method, body, timeout| {
            assert!(method == Method::GetChat);
            assert_eq!(timeout, GET_CHAT_TIMEOUT);
            let RequestBody::Json(body) = body else {
                panic!("expected numeric lookup request");
            };
            let route = RouteId(body["chat_id"].as_u64().unwrap());
            let (reply, result) = std::sync::mpsc::channel();
            requests
                .send(LookupRequest { route, reply })
                .map_err(|_| Failure::Exchange)?;
            let (status, body) = result
                .recv_timeout(timeout)
                .unwrap_or(Err(Failure::Exchange))?;
            Ok(HttpResponse {
                status,
                body: Box::new(Cursor::new(body)),
            })
        });
        (client, receive)
    }

    pub(crate) fn use_storage_policy(client: &mut BotClient, store: &MediaStorage) {
        client.delivery_policy = store.delivery_route_policy();
    }

    pub(crate) const BLOCKED_RESPONSE: &str =
        r#"{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}"#;

    fn response(status: u16, body: &'static str) -> HttpResponse {
        HttpResponse {
            status,
            body: Box::new(Cursor::new(body.as_bytes())),
        }
    }

    pub(super) fn private_lookup(
        method: Method,
        body: RequestBody,
        timeout: Duration,
    ) -> Result<HttpResponse, Failure> {
        assert!(method == Method::GetChat);
        assert_eq!(timeout, GET_CHAT_TIMEOUT);
        let RequestBody::Json(body) = body else {
            panic!("expected JSON");
        };
        let id = body["chat_id"].as_i64().unwrap();
        let body = json!({"ok": true, "result": {"id": id, "type": "private"}});
        Ok(HttpResponse {
            status: 200,
            body: Box::new(Cursor::new(body.to_string().into_bytes())),
        })
    }

    fn assert_lookup_error(client: &BotClient, route: RouteId, expected: Error) {
        let error = client.get_chat(route).err().expect("lookup issued proof");
        assert_eq!(error, expected);
        assert!(std::error::Error::source(&error).is_none());
        let diagnostic = format!("{error} {error:?}");
        for private in [
            "api.telegram.org",
            "mock-key",
            "private-content",
            "2001",
            "2002",
            "9876543",
        ] {
            assert!(!diagnostic.contains(private));
        }
    }

    #[test]
    fn get_chat_verifies_the_exact_allowlisted_private_route() {
        let (client, calls) = mock(|method, body, timeout| {
            assert_eq!(method.name(), "getChat");
            let RequestBody::Json(body) = body else {
                panic!("expected JSON");
            };
            assert_eq!(body, json!({"chat_id": 2001}));
            assert_eq!(timeout, Duration::from_secs(5));
            Ok(response(
                200,
                r#"{"ok":true,"result":{"id":2001,"type":"private","first_name":"private-content"}}"#,
            ))
        });
        assert!(client.get_chat(LOOKUP_ROUTE).unwrap().route() == LOOKUP_ROUTE);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn get_chat_denies_invalid_and_unlisted_routes_before_http() {
        let (client, calls) = mock(|_, _, _| panic!("denied route reached HTTP"));
        for route in [RouteId(0), RouteId(i64::MAX as u64 + 1), RouteId(2002)] {
            assert_lookup_error(&client, route, Error::Terminal(Failure::InvalidLookupRoute));
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn get_chat_distinguishes_identity_rejection_from_invalid_results() {
        for (result, failure) in [
            (r#"{"id":2001,"type":"group"}"#, Failure::Rejected),
            (r#"{"id":2001,"type":"private-content"}"#, Failure::Rejected),
            (r#"{"id":9876543,"type":"private"}"#, Failure::Rejected),
            (r#"{"id":0,"type":"private"}"#, Failure::Rejected),
            (r#"{"id":-2001,"type":"private"}"#, Failure::Rejected),
            (r#"{"type":"private"}"#, Failure::InvalidResponse),
            (
                r#"{"id":"2001","type":"private"}"#,
                Failure::InvalidResponse,
            ),
            (
                r#"{"id":9223372036854775808,"type":"private"}"#,
                Failure::InvalidResponse,
            ),
            (r#"{"id":2001}"#, Failure::InvalidResponse),
            (
                r#"{"id":2001,"type":{"private":null}}"#,
                Failure::InvalidResponse,
            ),
            (r#"[2001,"private"]"#, Failure::InvalidResponse),
        ] {
            let (client, calls) = mock(move |_, _, _| {
                let body = format!(r#"{{"ok":true,"result":{result}}}"#);
                Ok(HttpResponse {
                    status: 200,
                    body: Box::new(Cursor::new(body.into_bytes())),
                })
            });
            assert_lookup_error(&client, LOOKUP_ROUTE, Error::Terminal(failure));
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn get_chat_classifies_bot_api_errors_without_disclosing_the_body() {
        for (status, body, expected) in [
            (
                403,
                r#"{"ok":false,"error_code":403,"description":"Forbidden: private-content"}"#,
                Error::Terminal(Failure::Rejected),
            ),
            (
                400,
                r#"{"ok":false,"error_code":400,"description":"Bad Request: chat not found"}"#,
                Error::Terminal(Failure::Rejected),
            ),
            (
                408,
                r#"{"ok":false,"error_code":408}"#,
                Error::Retryable(Failure::Rejected),
            ),
            (
                503,
                r#"{"ok":false,"error_code":503}"#,
                Error::Retryable(Failure::Rejected),
            ),
            (
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":33}}"#,
                Error::RateLimited {
                    retry_after: Duration::from_secs(33),
                },
            ),
            (
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":0}}"#,
                Error::Terminal(Failure::InvalidResponse),
            ),
            (
                500,
                r#"{"ok":false,"error_code":503}"#,
                Error::Terminal(Failure::InvalidResponse),
            ),
            (
                302,
                r#"{"ok":true,"result":{"id":2001,"type":"private"}}"#,
                Error::Terminal(Failure::InvalidResponse),
            ),
            (
                502,
                "invalid JSON https://api.telegram.org/botmock-key private-content",
                Error::Terminal(Failure::InvalidResponse),
            ),
        ] {
            let (client, calls) = mock(move |_, _, _| Ok(response(status, body)));
            assert_lookup_error(&client, LOOKUP_ROUTE, expected);
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn get_chat_retries_are_caller_owned_after_transport_failure() {
        for failure in [Failure::Connect, Failure::Exchange] {
            let (client, calls) = mock(move |_, _, _| Err(failure));
            assert_lookup_error(&client, LOOKUP_ROUTE, Error::Retryable(failure));
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }

        struct TimedOutBody;
        impl Read for TimedOutBody {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::new(io::ErrorKind::TimedOut, "mock-key"))
            }
        }

        let (client, calls) = mock(|_, _, _| {
            Ok(HttpResponse {
                status: 200,
                body: Box::new(TimedOutBody),
            })
        });
        assert_lookup_error(&client, LOOKUP_ROUTE, Error::Retryable(Failure::Exchange));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn get_chat_bounds_the_response_read() {
        let read_count = Arc::new(AtomicUsize::new(0));
        let observed = read_count.clone();
        let (client, calls) = mock(move |_, _, _| {
            Ok(HttpResponse {
                status: 200,
                body: Box::new(CountingRead {
                    body: io::repeat(b'x'),
                    count: observed.clone(),
                }),
            })
        });
        assert_lookup_error(
            &client,
            LOOKUP_ROUTE,
            Error::Terminal(Failure::ResponseTooLarge),
        );
        assert_eq!(
            read_count.load(Ordering::Relaxed) as u64,
            MAX_RESPONSE_BYTES + 1
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn control_poll_rejects_the_whole_batch_when_one_wire_update_is_malformed() {
        let (client, calls) = mock(|method, body, timeout| {
            assert!(method == Method::GetUpdates);
            assert_eq!(timeout, Duration::from_secs(10));
            let RequestBody::Json(body) = body else {
                panic!("expected JSON");
            };
            assert_eq!(body["offset"], 40);
            Ok(response(
                200,
                r#"{"ok":true,"result":[
                    {"update_id":40,"message":{"message_id":1,"date":100,"from":{"id":"11"}}},
                    {"update_id":41,"message":{"message_id":2,"date":100,"from":{"id":11},
                        "chat":{"id":22,"type":"private"},"text":"/arm",
                        "entities":[{"type":"bot_command","offset":0,"length":4}]}}
                ]}"#,
            ))
        });
        let mut client = Arc::new(client);
        let mut session = PollSession::new(40, None).unwrap();
        let (tx, _) = std::sync::mpsc::sync_channel(1);
        for _ in 0..2 {
            assert_eq!(
                session.step(
                    &mut client,
                    std::time::Instant::now,
                    || false,
                    |_, _| panic!("malformed batch dispatched"),
                    &tx,
                ),
                Step::Fault(Error::Retryable(Failure::InvalidResponse))
            );
            assert_eq!(session.offset(), 40);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn control_poll_honors_full_retry_after_from_http_return() {
        let elapsed = Arc::new(AtomicUsize::new(0));
        let request_time = elapsed.clone();
        let (client, calls) = mock(move |method, body, _| {
            assert!(method == Method::GetUpdates);
            let RequestBody::Json(body) = body else {
                panic!("expected JSON");
            };
            assert_eq!(body["offset"], 40);
            match request_time.load(Ordering::Relaxed) {
                0 => {
                    request_time.store(4, Ordering::Relaxed);
                    Ok(response(
                        429,
                        r#"{"ok":false,"error_code":429,"parameters":{"retry_after":90}}"#,
                    ))
                }
                94 => Ok(response(200, r#"{"ok":true,"result":[]}"#)),
                _ => panic!("polled before the rate limit elapsed"),
            }
        });
        let mut client = Arc::new(client);
        let mut session = PollSession::new(40, None).unwrap();
        let (tx, _) = std::sync::mpsc::sync_channel(1);
        let start = std::time::Instant::now();
        let mut step = || {
            session.step(
                &mut client,
                || start + Duration::from_secs(elapsed.load(Ordering::Relaxed) as u64),
                || false,
                |_, _| panic!("unexpected dispatch"),
                &tx,
            )
        };
        assert_eq!(step(), Step::Waiting(Duration::from_secs(90)));
        elapsed.store(93, Ordering::Relaxed);
        assert_eq!(step(), Step::Waiting(Duration::from_secs(1)));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        elapsed.store(94, Ordering::Relaxed);
        assert_eq!(step(), Step::Ready);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(session.offset(), 40);
    }

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let target = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target");
            fs::create_dir_all(&target).unwrap();
            let root = target.join(format!(
                "telegram-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&root).unwrap();
            Self(root)
        }

        fn file(&self, name: &str) -> File {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(self.0.join(name))
                .unwrap()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn poll_limits_filter_and_caller_owned_offset() {
        let (client, calls) = mock(|method, body, timeout| {
            assert!(method == Method::GetUpdates);
            let RequestBody::Json(body) = body else {
                panic!("expected JSON")
            };
            let (offset, wait) = if timeout == Duration::from_secs(5) {
                (0, 0)
            } else {
                assert_eq!(timeout, Duration::from_secs(55));
                (i64::MAX, 50)
            };
            assert_eq!(
                body,
                json!({
                    "offset": offset,
                    "limit": 100,
                    "timeout": wait,
                    "allowed_updates": ["message", "callback_query"],
                })
            );
            Ok(response(
                200,
                r#"{"ok":true,"result":[
                {"update_id":0,"edited_message":{}},
                {"update_id":9223372036854775807,"poll":{}}
            ]}"#,
            ))
        });
        assert_eq!(
            client.get_updates(-1, 0, MAX_UPDATES).err(),
            Some(Error::Terminal(Failure::InvalidOffset))
        );
        assert_eq!(
            client.get_updates(0, 51, MAX_UPDATES).err(),
            Some(Error::Terminal(Failure::InvalidPollWait))
        );
        for limit in [0, MAX_UPDATES + 1] {
            assert_eq!(
                client.get_updates(0, 0, limit).err(),
                Some(Error::Terminal(Failure::InvalidPollLimit))
            );
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        let updates = client.get_updates(0, 0, MAX_UPDATES).unwrap();
        assert_eq!(updates.len(), 2);
        assert!(
            updates
                .iter()
                .all(|update| matches!(update.kind, UpdateKind::Unsupported))
        );
        assert_eq!(updates[0].update_id, 0);
        assert_eq!(updates[0].next_offset(), Ok(1));
        assert_eq!(updates[1].update_id, i64::MAX);
        assert_eq!(
            updates[1].next_offset(),
            Err(Error::Terminal(Failure::InvalidOffset))
        );
        client.get_updates(i64::MAX, 50, MAX_UPDATES).unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn updates_preserve_message_sender_and_callback_context() {
        let (client, _) = mock(|_, _, _| {
            Ok(response(
                200,
                r#"{"ok":true,"result":[
            {"update_id":1,"message":{"message_id":31,"date":100,"from":{"id":1001},
                "chat":{"id":2001,"type":"private"},"text":"/arm",
                "entities":[{"type":"bot_command","offset":0,"length":4}]}},
            {"update_id":2,"message":{"message_id":32,"date":101,"sender_chat":{"id":-2002,"type":"channel"},
                "chat":{"id":-2003,"type":"supergroup"}}},
            {"update_id":3,"callback_query":{"id":"accessible","from":{"id":1002},"data":"arm",
                "message":{"message_id":33,"date":102,"chat":{"id":2001,"type":"private"}}}},
            {"update_id":4,"callback_query":{"id":"inaccessible",
                "message":{"message_id":34,"date":0,"chat":{"id":-2004,"type":"group"}}}},
            {"update_id":5,"callback_query":{"id":"inline","inline_message_id":"inline-id"}},
            {"update_id":6,"callback_query":{"id":"no-context"}},
            {"update_id":7,"message":{"message_id":37,"date":103}}
        ]}"#,
            ))
        });
        let updates = client.get_updates(0, 2, MAX_UPDATES).unwrap();
        let UpdateKind::Message(message) = &updates[0].kind else {
            panic!("expected message")
        };
        assert!(message.from.as_ref().unwrap().id == UserId(1001));
        let chat = message.chat.as_ref().unwrap();
        assert!(chat.id == CHAT && chat.kind == ChatKind::Private);
        assert!(message.text.as_deref() == Some("/arm"));
        let entity = &message.entities[0];
        assert!((entity.kind.as_str(), entity.offset, entity.length) == ("bot_command", 0, 4));

        let UpdateKind::Message(message) = &updates[1].kind else {
            panic!("expected message")
        };
        assert!(message.from.is_none());
        let sender_chat = message.sender_chat.as_ref().unwrap();
        assert!(sender_chat.id == ChatId(-2002) && sender_chat.kind == ChatKind::Channel);
        assert!(message.chat.as_ref().unwrap().id == ChatId(-2003));

        let callbacks: Vec<_> = updates[2..6]
            .iter()
            .map(|update| match &update.kind {
                UpdateKind::CallbackQuery(callback) => callback,
                _ => panic!("expected callback"),
            })
            .collect();
        assert!(callbacks[0].id == "accessible" && callbacks[0].data.as_deref() == Some("arm"));
        assert!(callbacks[0].from.as_ref().unwrap().id == UserId(1002));
        assert!(
            matches!(&callbacks[0].context, CallbackContext::Message(message)
            if message.message_id == 33 && message.chat.as_ref().unwrap().id == CHAT)
        );
        assert!(callbacks[1].from.is_none() && callbacks[1].data.is_none());
        assert!(
            matches!(&callbacks[1].context, CallbackContext::Inaccessible { chat: Some(chat), message_id: 34 }
            if chat.id == ChatId(-2004) && chat.kind == ChatKind::Group)
        );
        assert!(
            matches!(&callbacks[2].context, CallbackContext::Inline { inline_message_id }
            if inline_message_id == "inline-id")
        );
        assert!(matches!(callbacks[3].context, CallbackContext::Missing));

        let UpdateKind::Message(message) = &updates[6].kind else {
            panic!("expected message")
        };
        assert!(message.chat.is_none() && message.from.is_none());
    }

    #[test]
    fn rejects_invalid_update_batches() {
        for payload in [
            r#"{"ok":true,"result":[{"update_id":-1}]}"#,
            r#"{"ok":true,"result":[{"message":{}}]}"#,
            r#"{"ok":true,"result":[[1,null,null]]}"#,
            r#"{"ok":true,"result":[{"update_id":1,"message":{"message_id":"bad","date":100}}]}"#,
            r#"{"ok":true,"result":[{"update_id":1,"message":{"message_id":1,"date":100,"chat":[2001,"private"]}}]}"#,
            r#"{"ok":true,"result":[{"update_id":1,"callback_query":{"id":"a","message":{"date":0,"message_id":1},"inline_message_id":"b"}}]}"#,
            r#"{"ok":true,"result":[{"update_id":1},{"update_id":2}]}"#,
        ] {
            let (client, _) = mock(move |_, _, _| Ok(response(200, payload)));
            assert_eq!(
                client.get_updates(0, 1, 1).err(),
                Some(Error::Retryable(Failure::InvalidResponse))
            );
        }
    }

    #[test]
    fn oversized_poll_can_retry_at_the_same_offset_without_skipping_updates() {
        const FIRST_ID: i64 = 41;
        const LAST_ID: i64 = 140;
        let text = "界".repeat(4_096);
        let (client, calls) = mock(move |method, body, _| {
            assert!(method == Method::GetUpdates);
            let RequestBody::Json(body) = body else {
                panic!("expected JSON")
            };
            let offset = body["offset"].as_i64().unwrap();
            let limit = body["limit"].as_u64().unwrap() as usize;
            let result: Vec<_> = (offset..=LAST_ID)
                .take(limit)
                .map(|id| {
                    json!({
                        "update_id": id,
                        "message": {
                            "message_id": id, "date": 100, "text": text,
                            "chat": {"id": 2001, "type": "private"}, "from": {"id": 1001}
                        }
                    })
                })
                .collect();
            let bytes = serde_json::to_vec(&json!({"ok": true, "result": result})).unwrap();
            Ok(HttpResponse {
                status: 200,
                body: Box::new(Cursor::new(bytes)),
            })
        });
        assert_eq!(
            client.get_updates(FIRST_ID, 0, MAX_UPDATES).err(),
            Some(Error::Retryable(Failure::ResponseTooLarge))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let first = client.get_updates(FIRST_ID, 0, 50).unwrap();
        let next_offset = first.last().unwrap().next_offset().unwrap();
        let rest = client.get_updates(next_offset, 0, 50).unwrap();
        assert_eq!(first.len(), 50);
        assert_eq!(rest.len(), 50);
        assert!(
            first
                .iter()
                .chain(&rest)
                .map(|update| update.update_id)
                .eq(FIRST_ID..=LAST_ID)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn encodes_text_buttons_and_callback_answer() {
        let (client, calls) = mock(|method, body, timeout| {
            assert_eq!(timeout, Duration::from_secs(120));
            let RequestBody::Json(body) = body else {
                panic!("expected JSON")
            };
            if method == Method::AnswerCallbackQuery {
                assert_eq!(body, json!({"callback_query_id":"fake-callback"}));
                return Ok(response(200, r#"{"ok":true,"result":true}"#));
            }
            assert!(method == Method::SendMessage);
            let expected = if body["text"] == "plain" {
                json!({"chat_id":2001,"text":"plain"})
            } else {
                json!({
                    "chat_id":2001,"text":"menu",
                    "reply_markup":{"inline_keyboard":[[{"text":"Status","callback_data":"status"}]]}
                })
            };
            assert!(body == expected);
            Ok(response(200, ACK))
        });
        let receipt = client.send_message(CHAT, "plain", &[]).unwrap();
        assert!(receipt.chat_id == CHAT && receipt.message_id == 46);
        client
            .send_message(
                CHAT,
                "menu",
                &[&[InlineButton {
                    text: "Status",
                    callback_data: "status",
                }]],
            )
            .unwrap();
        client.answer_callback_query("fake-callback").unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn streams_photo_and_rewound_video_with_metadata() {
        let fixture = Fixture::new();
        let photo = fixture.file("photo-fixture");
        (&photo).write_all(b"synthetic-photo").unwrap();
        let mut video = fixture.file("video-fixture");
        video.write_all(b"synthetic-video").unwrap();
        video.rewind().unwrap();
        video.read_exact(&mut [0; 5]).unwrap();
        let (client, calls) = mock(|method, body, _| {
            let RequestBody::Multipart(form) = body else {
                panic!("expected multipart")
            };
            let mut encoded = String::new();
            form.into_reader().read_to_string(&mut encoded).unwrap();
            let field = |key| format!("name=\"{key}\"\r\n\r\n");
            let has_value = |key, value| encoded.contains(&format!("{}{value}\r\n", field(key)));
            assert!(has_value("chat_id", "2001"));
            assert!(!encoded.contains(&field("parse_mode")));
            if method == Method::SendPhoto {
                assert!(encoded.contains("name=\"photo\"; filename=\"photo.jpg\""));
                assert!(
                    encoded
                        .to_ascii_lowercase()
                        .contains("content-type: image/jpeg")
                );
                assert!(encoded.contains("\r\n\r\nsynthetic-photo\r\n"));
                assert!(!encoded.contains(&field("caption")));
            } else {
                assert!(method == Method::SendVideo);
                assert!(encoded.contains("name=\"video\"; filename=\"video.mp4\""));
                assert!(
                    encoded
                        .to_ascii_lowercase()
                        .contains("content-type: video/mp4")
                );
                assert!(encoded.contains("\r\n\r\nsynthetic-video\r\n"));
                assert!(has_value("caption", "synthetic-caption"));
                assert!(has_value("duration", "5"));
                assert!(has_value("width", "640") && has_value("height", "360"));
                assert!(has_value("supports_streaming", "false"));
            }
            Ok(response(200, ACK))
        });
        assert!(client.send_photo(CHAT, photo, None).unwrap().message_id == 46);
        let options = VideoOptions {
            caption: Some("synthetic-caption"),
            duration_seconds: Some(5),
            width: Some(640),
            height: Some(360),
            supports_streaming: Some(false),
        };
        assert!(client.send_video(CHAT, video, options).unwrap().message_id == 46);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn file_bounds_are_checked_before_http() {
        let fixture = Fixture::new();
        let (client, calls) = mock(|_, body, _| {
            let RequestBody::Multipart(_) = body else {
                panic!("expected multipart")
            };
            Ok(response(200, ACK))
        });
        assert_eq!(
            client
                .send_photo(CHAT, File::open(&fixture.0).unwrap(), None)
                .err(),
            Some(Error::Terminal(Failure::InvalidMedia))
        );
        assert_eq!(
            client.send_photo(CHAT, fixture.file("empty"), None).err(),
            Some(Error::Terminal(Failure::MediaSize))
        );
        assert_eq!(client.video_max_bytes, 45_000_000);
        let video = fixture.file("video-limit");
        video.set_len(client.video_max_bytes + 1).unwrap();
        assert_eq!(
            client
                .send_video(CHAT, video.try_clone().unwrap(), VideoOptions::default())
                .err(),
            Some(Error::Terminal(Failure::MediaSize))
        );
        let photo = fixture.file("photo-limit");
        photo.set_len(PHOTO_MAX_BYTES + 1).unwrap();
        assert_eq!(
            client
                .send_photo(CHAT, photo.try_clone().unwrap(), None)
                .err(),
            Some(Error::Terminal(Failure::MediaSize))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        video.set_len(client.video_max_bytes).unwrap();
        photo.set_len(PHOTO_MAX_BYTES).unwrap();
        client
            .send_video(CHAT, video, VideoOptions::default())
            .unwrap();
        client.send_photo(CHAT, photo, None).unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn changed_file_cannot_overrun_length_or_finish_after_early_eof() {
        let fixture = Fixture::new();
        let mut video = fixture.file("grows");
        video.write_all(b"original").unwrap();
        let writer = video.try_clone().unwrap();
        let (client, _) = mock(move |_, body, _| {
            let RequestBody::Multipart(form) = body else {
                panic!("expected multipart")
            };
            // Write without moving the upload cursor.
            writer.write_all_at(b"growth", 8).unwrap();
            let mut encoded = String::new();
            form.into_reader().read_to_string(&mut encoded).unwrap();
            assert!(encoded.contains("\r\n\r\noriginal\r\n"));
            assert!(!encoded.contains("growth"));
            Ok(response(200, ACK))
        });
        client
            .send_video(CHAT, video, VideoOptions::default())
            .unwrap();

        let mut video = fixture.file("shrinks");
        video.write_all(b"original").unwrap();
        let writer = video.try_clone().unwrap();
        let (client, calls) = mock(move |_, body, _| {
            let RequestBody::Multipart(form) = body else {
                panic!("expected multipart")
            };
            writer.set_len(4).unwrap();
            let error = io::copy(&mut form.into_reader(), &mut io::sink()).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
            Err(Failure::Exchange)
        });
        assert_eq!(
            client
                .send_video(CHAT, video, VideoOptions::default())
                .err(),
            Some(Error::Ambiguous(Failure::Exchange))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn distinguishes_rate_limits_rejections_and_uncertain_responses() {
        for (status, body, expected) in [
            (
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":12}}"#,
                Error::RateLimited {
                    retry_after: Duration::from_secs(12),
                },
            ),
            (
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":0}}"#,
                Error::Ambiguous(Failure::InvalidResponse),
            ),
            (
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":-1}}"#,
                Error::Ambiguous(Failure::InvalidResponse),
            ),
            (
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":4294967296}}"#,
                Error::Ambiguous(Failure::InvalidResponse),
            ),
            (
                403,
                r#"{"ok":false,"error_code":403,"description":"fake-private-id"}"#,
                Error::Terminal(Failure::Rejected),
            ),
            (
                500,
                r#"{"ok":false,"error_code":500}"#,
                Error::Ambiguous(Failure::Rejected),
            ),
            (302, ACK, Error::Ambiguous(Failure::InvalidResponse)),
            (
                200,
                r#"{"ok":true}"#,
                Error::Ambiguous(Failure::InvalidResponse),
            ),
            (
                200,
                r#"{"ok":true,"result":{"message_id":46,"chat":{"id":9876543}}}"#,
                Error::Ambiguous(Failure::InvalidResponse),
            ),
            (
                200,
                r#"{"ok":true,"result":{"message_id":0,"chat":{"id":2001}}}"#,
                Error::Ambiguous(Failure::PendingMessage),
            ),
            (
                200,
                r#"[true,{"message_id":46,"chat":{"id":2001}},null,null]"#,
                Error::Ambiguous(Failure::InvalidResponse),
            ),
            (
                200,
                r#"{"ok":true,"result":[{"id":2001},46]}"#,
                Error::Ambiguous(Failure::InvalidResponse),
            ),
            (
                200,
                "not json https://api.telegram.org/botmock-key private-content",
                Error::Ambiguous(Failure::InvalidResponse),
            ),
        ] {
            let (client, calls) = mock(move |_, _, _| Ok(response(status, body)));
            let error = client
                .send_message(CHAT, "private-content", &[])
                .err()
                .unwrap();
            assert_eq!(error, expected);
            let diagnostic = format!("{error} {error:?}");
            for private in [
                "mock-key",
                "api.telegram.org",
                "private-content",
                "9876543",
                "fake-private-id",
            ] {
                assert!(!diagnostic.contains(private));
            }
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }

        let (client, _) = mock(|_, _, _| Ok(response(200, r#"{"ok":true,"result":false}"#)));
        assert_eq!(
            client.answer_callback_query("fake-callback"),
            Err(Error::Ambiguous(Failure::InvalidResponse))
        );
    }

    #[test]
    fn bounds_response_reads_and_never_resends_on_exchange_failure() {
        let read_count = Arc::new(AtomicUsize::new(0));
        let observed = read_count.clone();
        let (client, calls) = mock(move |_, _, _| {
            let observed = observed.clone();
            let body = io::repeat(b'x').take(MAX_RESPONSE_BYTES + 17);
            let body = CountingRead {
                body,
                count: observed,
            };
            Ok(HttpResponse {
                status: 200,
                body: Box::new(body),
            })
        });
        assert_eq!(
            client.send_message(CHAT, "synthetic", &[]).err(),
            Some(Error::Ambiguous(Failure::ResponseTooLarge))
        );
        assert_eq!(
            read_count.load(Ordering::Relaxed) as u64,
            MAX_RESPONSE_BYTES + 1
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        struct LostBody;
        impl Read for LostBody {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("private-content mock-key"))
            }
        }
        let (client, calls) = mock(|_, _, _| {
            Ok(HttpResponse {
                status: 200,
                body: Box::new(LostBody),
            })
        });
        let error = client.send_message(CHAT, "synthetic", &[]).err().unwrap();
        assert_eq!(error, Error::Ambiguous(Failure::Exchange));
        assert!(!format!("{error} {error:?}").contains("mock-key"));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            client.get_updates(0, 0, MAX_UPDATES).err(),
            Some(Error::Retryable(Failure::Exchange))
        );

        for (failure, expected) in [
            (Failure::Connect, Error::Retryable(Failure::Connect)),
            (Failure::Exchange, Error::Ambiguous(Failure::Exchange)),
        ] {
            let (client, calls) = mock(move |_, _, _| Err(failure));
            assert_eq!(
                client.send_message(CHAT, "synthetic", &[]).err(),
                Some(expected)
            );
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
    }

    struct CountingRead<R> {
        body: R,
        count: Arc<AtomicUsize>,
    }

    impl<R: Read> Read for CountingRead<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let count = self.body.read(buf)?;
            self.count.fetch_add(count, Ordering::Relaxed);
            Ok(count)
        }
    }

    pub(crate) fn mock_send<F, Fut>(exchange: F) -> (BotClient, Arc<AtomicUsize>)
    where
        F: Fn(reqwest::Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<reqwest::Response, Failure>> + 'static,
    {
        let (client, _) = mock(|_, _, _| panic!("unexpected blocking dispatch"));
        with_mock_send(client, exchange)
    }

    pub(crate) fn with_hosted_send<F, Fut>(
        client: BotClient,
        exchange: F,
    ) -> (BotClient, Arc<AtomicUsize>)
    where
        F: Fn(reqwest::Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<reqwest::Response, Failure>> + 'static,
    {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let exchange = Arc::new(exchange);
        let (client, _) = with_mock_send(client, move |request| {
            let exchange = exchange.clone();
            let observed = observed.clone();
            async move {
                if request.url().path() == "/botsynthetic/getChat" {
                    let body: serde_json::Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    let chat =
                        json!({"ok": true, "result": {"id": body["chat_id"], "type": "private"}});
                    return Ok(async_response(200, chat.to_string()));
                }
                if request.url().path() == "/botsynthetic/setMyCommands" {
                    return Ok(async_response(200, r#"{"ok":true,"result":true}"#));
                }
                observed.fetch_add(1, Ordering::Relaxed);
                exchange(request).await
            }
        });
        (client, calls)
    }

    pub(crate) fn with_mock_send<F, Fut>(
        mut client: BotClient,
        exchange: F,
    ) -> (BotClient, Arc<AtomicUsize>)
    where
        F: Fn(reqwest::Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<reqwest::Response, Failure>> + 'static,
    {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        client.send_http.exchange = Some(Box::new(move |request| {
            observed.fetch_add(1, Ordering::Relaxed);
            Box::pin(exchange(request))
        }));
        (client, calls)
    }

    #[test]
    fn private_command_menus_use_only_exact_verified_control_chats() {
        let input = include_str!("../../../config.example.toml")
            .replace(
                "control = []",
                "control = [{ actor = 1001, route = 2002 }, { actor = 1002, route = 2002 }, \
                 { actor = 1003, route = 2003 }, { actor = 1004, route = 2004 }, \
                 { actor = 1005, route = 2001 }, { actor = 1006, route = 2005 }]",
            )
            .replace("delivery_routes = []", "delivery_routes = [2001, 2006]");
        let settings = Settings::parse(&input).unwrap();
        let client = lookup_client(&settings);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = requests.clone();
        let (mut client, _) = with_mock_send(client, move |request| {
            let observed = observed.clone();
            async move {
                assert!(*request.timeout().unwrap() <= Duration::from_secs(5));
                let method = request.url().path().rsplit('/').next().unwrap().to_owned();
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                let result = if method == "getChat" {
                    let id = body["chat_id"].as_i64().unwrap();
                    match id {
                        2001 | 2002 => json!({ "id": id, "type": "private" }),
                        2003 => json!({ "id": 2002, "type": "private" }),
                        2004 => json!({ "id": id, "type": "group" }),
                        2005 => json!([id, "private"]),
                        _ => panic!("unexpected chat lookup"),
                    }
                } else {
                    assert_eq!(method, "setMyCommands");
                    json!(true)
                };
                observed.lock().unwrap().push((method, body));
                Ok(async_response(
                    200,
                    json!({ "ok": true, "result": result }).to_string(),
                ))
            }
        });
        let clock = TestClock::install(&mut client);
        let client = Arc::new(client);
        // The independent verifier issues delivery proofs before menu setup starts.
        let verifier = start_test_verifier(&client);
        let delivery_routes = [RouteId(2001), RouteId(2006)];
        wait_for_proof(&verifier, delivery_routes[0]);
        clock.advance_to(&client, Duration::from_secs(1));
        wait_for_proof(&verifier, delivery_routes[1]);
        let proofs = delivery_routes.map(|route| verifier.status(route).unwrap());
        client.configure_command_menus(|| false);
        assert_eq!(
            delivery_routes.map(|route| verifier.status(route).unwrap()),
            proofs,
        );
        assert_eq!(client.verification.routes(), delivery_routes);

        let commands = control::COMMANDS
            .map(|command| json!({ "command": command.name, "description": command.description }));
        let lookup = |id| ("getChat".to_owned(), json!({ "chat_id": id }));
        let register = |id| {
            (
                "setMyCommands".to_owned(),
                json!({ "scope": { "type": "chat", "chat_id": id }, "commands": commands }),
            )
        };
        assert_eq!(
            *requests.lock().unwrap(),
            [
                lookup(2002),
                register(2002),
                lookup(2003),
                lookup(2004),
                lookup(2001),
                register(2001),
                lookup(2005),
            ],
        );
    }

    #[test]
    fn private_command_menu_rate_limit_ends_the_pass_at_either_stage() {
        for limited_method in ["getChat", "setMyCommands"] {
            let input = include_str!("../../../config.example.toml")
                .replace(
                    "control = []",
                    "control = [{ actor = 1001, route = 2002 }, { actor = 1002, route = 2003 }]",
                )
                .replace("delivery_routes = []", "delivery_routes = [2001]");
            let settings = Settings::parse(&input).unwrap();
            let client = lookup_client(&settings);
            let (client, calls) = with_mock_send(client, move |request| async move {
                let limited = request.url().path().ends_with(limited_method);
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                if limited {
                    Ok(async_response(
                        429,
                        r#"{"ok":false,"error_code":429,"parameters":{"retry_after":60}}"#,
                    ))
                } else {
                    assert_eq!(body, json!({ "chat_id": 2002 }));
                    Ok(async_response(
                        200,
                        r#"{"ok":true,"result":{"id":2002,"type":"private"}}"#,
                    ))
                }
            });
            client.configure_command_menus(|| false);
            let expected = if limited_method == "getChat" { 1 } else { 2 };
            assert_eq!(calls.load(Ordering::Relaxed), expected);
        }
    }

    fn send_operation() -> Operation {
        Operation::new(Instant::now() + Duration::from_secs(5), None)
    }

    pub(crate) fn async_response(status: u16, body: impl Into<reqwest::Body>) -> reqwest::Response {
        http::Response::builder()
            .status(status)
            .body(body)
            .unwrap()
            .into()
    }

    pub(crate) async fn request_bytes(mut request: reqwest::Request) -> Result<Vec<u8>, Failure> {
        let body = request.body_mut().as_mut().unwrap();
        let mut bytes = Vec::new();
        while let Some(frame) = poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await {
            let frame = frame.map_err(|_| Failure::Exchange)?;
            bytes.extend_from_slice(&frame.into_data().unwrap());
        }
        Ok(bytes)
    }

    #[test]
    fn cancellable_video_streams_exact_multipart_length_and_fields() {
        let mut input = vec![b'v'; UPLOAD_CHUNK_BYTES * 3 + 17];
        let size = input.len();
        input.extend_from_slice(b"past declared length");
        let (client, calls) = mock_send(move |request| async move {
            assert_eq!(request.method(), reqwest::Method::POST);
            assert_eq!(
                request.url().as_str(),
                "https://api.telegram.org/botsynthetic/sendVideo"
            );
            let declared: usize = request.headers()["content-length"]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            let content_type = request.headers()["content-type"].to_str().unwrap();
            let boundary = content_type
                .strip_prefix("multipart/form-data; boundary=")
                .unwrap()
                .to_owned();
            let file_start = b"\r\n\r\n";
            let bytes = request_bytes(request).await?;
            assert_eq!(declared, bytes.len());
            let wire = String::from_utf8_lossy(&bytes);
            let tail = format!("\r\n--{boundary}--\r\n");
            let header = wire.find("name=\"video\"").unwrap();
            let start = header
                + bytes[header..]
                    .windows(file_start.len())
                    .position(|w| w == file_start)
                    .unwrap()
                + file_start.len();
            assert_eq!(bytes.len() - tail.len() - start, size);
            assert!(bytes[start..start + size].iter().all(|&b| b == b'v'));
            assert!(wire.ends_with(&tail));
            for field in [
                "name=\"chat_id\"\r\n\r\n2001",
                "name=\"caption\"\r\n\r\nsynthetic",
                "name=\"duration\"\r\n\r\n5",
                "name=\"width\"\r\n\r\n16",
                "name=\"height\"\r\n\r\n12",
                "name=\"supports_streaming\"\r\n\r\ntrue",
                "filename=\"video.mp4\"",
                "Content-Type: video/mp4",
            ] {
                assert!(wire.contains(field), "missing {field}");
            }
            Ok(async_response(200, ACK))
        });
        let receipt = client
            .send_media_stream(
                CHAT,
                None,
                size as u64,
                StreamMedia::Video(VideoOptions {
                    caption: Some("synthetic"),
                    duration_seconds: Some(5),
                    width: Some(16),
                    height: Some(12),
                    supports_streaming: Some(true),
                }),
                &send_operation(),
                |_| Cursor::new(input),
            )
            .unwrap();
        assert!(receipt.chat_id == CHAT && receipt.message_id == 46);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cancellable_video_rejects_short_input_and_early_success() {
        let (client, calls) = mock_send(|request| async {
            assert_eq!(request_bytes(request).await, Err(Failure::Exchange));
            Err(Failure::Exchange)
        });
        assert_eq!(
            client
                .send_media_stream(
                    CHAT,
                    None,
                    10,
                    StreamMedia::Video(VideoOptions::default()),
                    &send_operation(),
                    |_| { Cursor::new(b"short") }
                )
                .err(),
            Some(Error::Ambiguous(Failure::Exchange))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let (client, calls) = mock_send(|_| async { Ok(async_response(200, ACK)) });
        assert_eq!(
            client
                .send_media_stream(
                    CHAT,
                    None,
                    10,
                    StreamMedia::Video(VideoOptions::default()),
                    &send_operation(),
                    |_| { Cursor::new(b"0123456789") }
                )
                .err(),
            Some(Error::Ambiguous(Failure::Exchange))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cancellable_sends_stop_before_dispatch() {
        let (client, calls) = mock_send(|_| async { panic!("unexpected dispatch") });
        let cancelled = send_operation();
        cancelled.cancel();
        for operation in [cancelled, Operation::new(Instant::now(), None)] {
            assert_eq!(
                client
                    .send_media_stream::<Cursor<&[u8]>>(
                        CHAT,
                        None,
                        10,
                        StreamMedia::Video(VideoOptions::default()),
                        &operation,
                        |_| panic!("unexpected reader")
                    )
                    .err(),
                Some(Error::NotStarted)
            );
            assert_eq!(
                client
                    .send_message_cancellable(CHAT, "synthetic", &[], &operation)
                    .err(),
                Some(Error::NotStarted)
            );
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    struct ReadWith<F>(F);

    impl<F: FnMut(&mut [u8]) -> io::Result<usize>> Read for ReadWith<F> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            (self.0)(buf)
        }
    }

    #[test]
    fn cancellable_video_stops_stalled_exchange_and_joins_reader() {
        for block_read in [false, true] {
            let stop = send_operation();
            let (request_started, dispatched) = std::sync::mpsc::channel();
            let (read_started, reading) = std::sync::mpsc::channel();
            let (late_receipt, response) = tokio::sync::oneshot::channel();
            let response = std::sync::Mutex::new(Some(response));
            let (client, calls) = mock_send(move |request| {
                let response = response.lock().unwrap().take().unwrap();
                // Simulate the connection task keeping an unpolled request body.
                tokio::spawn(async move {
                    std::future::pending::<()>().await;
                    drop(request);
                });
                request_started.send(()).unwrap();
                async { Ok(async_response(200, response.await.unwrap())) }
            });
            let reads = AtomicUsize::new(0);
            let reader_stopped = AtomicBool::new(false);
            thread::scope(|scope| {
                let operation = &stop;
                let cancel = scope.spawn(move || {
                    dispatched.recv_timeout(Duration::from_secs(2)).unwrap();
                    reading.recv_timeout(Duration::from_secs(2)).unwrap();
                    operation.cancel();
                });
                let result = client.send_media_stream(
                    CHAT,
                    None,
                    (UPLOAD_CHUNK_BYTES * 8) as u64,
                    StreamMedia::Video(VideoOptions::default()),
                    &stop,
                    |read_operation| {
                        let reads = &reads;
                        let reader_stopped = &reader_stopped;
                        ReadWith(move |buf: &mut [u8]| {
                            let read = reads.fetch_add(1, Ordering::Relaxed) + 1;
                            if read == 2 {
                                read_started.send(()).unwrap();
                                if block_read {
                                    read_operation.wait_cancelled();
                                    reader_stopped.store(true, Ordering::Relaxed);
                                    return read_operation.check().map(|()| 0);
                                }
                            }
                            buf.fill(1);
                            Ok(buf.len())
                        })
                    },
                );
                cancel.join().unwrap();
                assert_eq!(result.err(), Some(Error::Ambiguous(Failure::Exchange)));
            });
            assert!(late_receipt.send(ACK).is_err());
            assert_eq!(reads.load(Ordering::Relaxed), 2);
            assert_eq!(reader_stopped.load(Ordering::Relaxed), block_read);
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            assert!(Instant::now() < stop.deadline());
        }
    }

    #[test]
    fn cancellable_text_reuses_request_and_response_classification_once() {
        let limits = r#"{"ok":false,"error_code":429,"parameters":{"retry_after":7}}"#;
        let rejection = r#"{"ok":false,"error_code":403}"#;
        let no_receipt = r#"{"ok":true,"result":{"message_id":0,"chat":{"id":2001}}}"#;
        let wrong_chat = r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2002}}}"#;
        for (status, body, expected) in [
            (200, ACK, None),
            (
                429,
                limits,
                Some(Error::RateLimited {
                    retry_after: Duration::from_secs(7),
                }),
            ),
            (403, rejection, Some(Error::Terminal(Failure::Rejected))),
            (
                200,
                no_receipt,
                Some(Error::Ambiguous(Failure::PendingMessage)),
            ),
            (
                200,
                wrong_chat,
                Some(Error::Ambiguous(Failure::InvalidResponse)),
            ),
            (200, "", Some(Error::Ambiguous(Failure::InvalidResponse))),
        ] {
            let (client, calls) = mock_send(move |request| async move {
                assert_eq!(
                    request.url().as_str(),
                    "https://api.telegram.org/botsynthetic/sendMessage"
                );
                assert_eq!(request.headers()["content-type"], "application/json");
                assert_eq!(
                    serde_json::from_slice::<Value>(request.body().unwrap().as_bytes().unwrap())
                        .unwrap(),
                    json!({"chat_id": 2001, "text": "synthetic", "reply_markup": {"inline_keyboard": [[{"text": "Test", "callback_data": "test"}]]}})
                );
                Ok(async_response(status, body))
            });
            let buttons = &[&[InlineButton {
                text: "Test",
                callback_data: "test",
            }][..]];
            let result =
                client.send_message_cancellable(CHAT, "synthetic", buttons, &send_operation());
            match expected {
                Some(error) => assert_eq!(result.err(), Some(error)),
                None => assert_eq!(result.unwrap().message_id, 46),
            }
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn cancellable_video_preserves_rate_limit_before_body_is_drained() {
        let (client, calls) = mock_send(|_| async {
            Ok(async_response(
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":7}}"#,
            ))
        });
        let operation = send_operation();
        assert_eq!(
            client
                .send_media_stream(
                    CHAT,
                    None,
                    (UPLOAD_CHUNK_BYTES * 3) as u64,
                    StreamMedia::Video(VideoOptions::default()),
                    &operation,
                    |_| io::repeat(0),
                )
                .err(),
            Some(Error::RateLimited {
                retry_after: Duration::from_secs(7)
            })
        );
        assert!(!operation.is_cancelled());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cancellable_video_dispatches_once_when_response_is_lost() {
        let (client, calls) = mock_send(|request| async {
            assert!(request_bytes(request).await?.ends_with(b"--\r\n"));
            Err(Failure::Exchange)
        });
        assert_eq!(
            client
                .send_media_stream(
                    CHAT,
                    None,
                    10,
                    StreamMedia::Video(VideoOptions::default()),
                    &send_operation(),
                    |_| { Cursor::new(b"0123456789") },
                )
                .err(),
            Some(Error::Ambiguous(Failure::Exchange))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cancellable_text_deadline_stops_pending_response_body() {
        let (sender, receiver) = mpsc::channel(1);
        let receiver = std::sync::Mutex::new(Some(receiver));
        let (client, calls) = mock_send(move |request| {
            assert!(*request.timeout().unwrap() <= Duration::from_millis(300));
            let body = UploadBody {
                receiver: receiver.lock().unwrap().take().unwrap(),
                remaining: ACK.len() as u64,
                drained: Arc::default(),
            };
            async { Ok(async_response(200, reqwest::Body::wrap(body))) }
        });
        let operation = Operation::new(Instant::now() + Duration::from_millis(300), None);
        assert_eq!(
            client
                .send_message_cancellable(CHAT, "synthetic", &[], &operation)
                .err(),
            Some(Error::Ambiguous(Failure::Exchange))
        );
        assert!(Instant::now() >= operation.deadline());
        assert!(sender.is_closed());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cancellable_video_reaps_stalled_dns_and_joins_reader_before_dispatch() {
        let (mut client, _) = mock(|_, _, _| panic!("unexpected blocking dispatch"));
        let (spawned, child) = std::sync::mpsc::channel();
        client.send_http = SendHttp::new(
            client.send_http.base.clone(),
            HostedResolver {
                lookup: Some(TestLookup {
                    command: || {
                        let mut command = Command::new("/bin/sleep");
                        command.arg("30");
                        command
                    },
                    spawned,
                }),
            },
        )
        .unwrap();
        let operation = send_operation();
        let (reading, active_read) = std::sync::mpsc::channel();
        let reader_stopped = AtomicBool::new(false);
        thread::scope(|scope| {
            let attempt = &operation;
            let cancel = scope.spawn(move || {
                let pid = child.recv_timeout(Duration::from_secs(2)).unwrap();
                active_read.recv_timeout(Duration::from_secs(2)).unwrap();
                attempt.cancel();
                pid
            });
            let result = client.send_media_stream(
                CHAT,
                None,
                10,
                StreamMedia::Video(VideoOptions::default()),
                &operation,
                |read_operation| {
                    let reader_stopped = &reader_stopped;
                    ReadWith(move |_: &mut [u8]| {
                        reading.send(()).unwrap();
                        read_operation.wait_cancelled();
                        reader_stopped.store(true, Ordering::Relaxed);
                        read_operation.check().map(|()| 0)
                    })
                },
            );
            let pid = cancel.join().unwrap();
            assert_eq!(result.err(), Some(Error::NotStarted));
            assert!(reader_stopped.load(Ordering::Relaxed));
            assert!(Instant::now() < operation.deadline());
            // SAFETY: WNOHANG queries our test child without blocking.
            let waited =
                unsafe { libc::waitpid(pid as libc::pid_t, std::ptr::null_mut(), libc::WNOHANG) };
            assert_eq!(waited, -1);
            assert_eq!(
                io::Error::last_os_error().raw_os_error(),
                Some(libc::ECHILD)
            );
        });
    }

    #[test]
    fn cancellable_response_is_bounded_and_late_receipt_is_discarded() {
        let (client, calls) = mock_send(|_| async {
            Ok(async_response(
                200,
                vec![b'x'; MAX_RESPONSE_BYTES as usize + 1],
            ))
        });
        assert_eq!(
            client
                .send_message_cancellable(CHAT, "synthetic", &[], &send_operation())
                .err(),
            Some(Error::Ambiguous(Failure::ResponseTooLarge))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let now = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let clock = now.clone();
        let operation = Operation::new(
            Instant::now() + Duration::from_secs(5),
            Some((100, Arc::new(move || Ok(clock.load(Ordering::Relaxed))))),
        );
        let (client, calls) = mock_send(move |_| {
            now.store(100, Ordering::Relaxed);
            async { Ok(async_response(200, ACK)) }
        });
        assert_eq!(
            client
                .send_message_cancellable(CHAT, "synthetic", &[], &operation)
                .err(),
            Some(Error::Ambiguous(Failure::Exchange))
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
}
