//! Hosted Telegram Bot API transport and control input adapter.
//!
//! Core policy owns authorization, delivery policy, and receipt reconciliation.

pub mod control;
pub mod service;

use std::{
    fmt,
    fs::File,
    io::{self, Read, Seek, Take},
    marker::PhantomData,
    time::Duration,
};

use reqwest::blocking::{
    Client,
    multipart::{Form, Part},
};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, MapAccess, Visitor, value::MapAccessDeserializer},
};
use serde_json::{Value, json};

use crate::config::{BotToken, Settings};

const ORIGIN: &str = "https://api.telegram.org";
const MAX_POLL_SECONDS: u32 = 50;
const POLL_HEADROOM_SECONDS: u32 = 5;
const MAX_UPDATES: usize = 100;
const MAX_RESPONSE_BYTES: u64 = 1024 * 1024;
const PHOTO_MAX_BYTES: u64 = 10_000_000;

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct ChatId(pub i64);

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
    InvalidMedia,
    MediaSize,
    Connect,
    Exchange,
    Rejected,
    /// Telegram accepted the send and has yet to assign a message ID.
    PendingMessage,
    InvalidResponse,
    ResponseTooLarge,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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

pub struct BotClient {
    http: Box<dyn Http>,
    video_max_bytes: u64,
    send_timeout: Duration,
}

impl BotClient {
    /// Construct a reusable client using validated startup configuration.
    pub fn new(token: &BotToken, settings: &Settings) -> Result<Self, Error> {
        let client = Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .referer(false)
            .no_proxy()
            // Avoid the HTTP backend's stale pooled-connection retry path.
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|_| Error::Terminal(Failure::RequestSetup))?;
        let delivery = settings.delivery();
        Ok(Self {
            http: Box::new(HostedHttp {
                client,
                base: format!("{ORIGIN}/bot{}", token.expose()),
            }),
            video_max_bytes: delivery.video_max_bytes,
            send_timeout: Duration::from_secs(delivery.attempt_timeout_seconds.into()),
        })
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
        if offset < 0 {
            return Err(Error::Terminal(Failure::InvalidOffset));
        }
        if wait_seconds > MAX_POLL_SECONDS {
            return Err(Error::Terminal(Failure::InvalidPollWait));
        }
        if !(1..=MAX_UPDATES).contains(&limit) {
            return Err(Error::Terminal(Failure::InvalidPollLimit));
        }
        let updates: Vec<Update> = self.call(
            Method::GetUpdates,
            RequestBody::Json(json!({
                "offset": offset,
                "limit": limit,
                "timeout": wait_seconds,
                "allowed_updates": ["message", "callback_query"],
            })),
            Duration::from_secs(u64::from(wait_seconds + POLL_HEADROOM_SECONDS)),
        )?;
        if updates.len() > limit {
            return Err(Error::Retryable(Failure::InvalidResponse));
        }
        Ok(updates)
    }

    pub fn answer_callback_query(&self, callback_query_id: &str) -> Result<(), Error> {
        let answered: bool = self.call(
            Method::AnswerCallbackQuery,
            RequestBody::Json(json!({ "callback_query_id": callback_query_id })),
            self.send_timeout,
        )?;
        if !answered {
            return Err(Error::Ambiguous(Failure::InvalidResponse));
        }
        Ok(())
    }

    pub fn send_message(
        &self,
        chat_id: ChatId,
        text: &str,
        buttons: &[&[InlineButton<'_>]],
    ) -> Result<Receipt, Error> {
        let mut body = json!({ "chat_id": chat_id, "text": text });
        if !buttons.is_empty() {
            body["reply_markup"] = json!({ "inline_keyboard": buttons });
        }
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
        let part = media_part(file, self.video_max_bytes, "video.mp4", "video/mp4")?;
        let mut form = media_form(chat_id, options.caption);
        for (field, value) in [
            ("duration", options.duration_seconds),
            ("width", options.width),
            ("height", options.height),
        ] {
            if let Some(value) = value {
                form = form.text(field, value.to_string());
            }
        }
        if let Some(streaming) = options.supports_streaming {
            form = form.text("supports_streaming", streaming.to_string());
        }
        self.send_to(
            Method::SendVideo,
            chat_id,
            RequestBody::Multipart(form.part("video", part)),
        )
    }

    fn send_to(
        &self,
        method: Method,
        chat_id: ChatId,
        body: RequestBody,
    ) -> Result<Receipt, Error> {
        let result: Object<SentMessage> = self.call(method, body, self.send_timeout)?;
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

    fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        body: RequestBody,
        timeout: Duration,
    ) -> Result<T, Error> {
        let response = self
            .http
            .post(method, body, timeout)
            .map_err(|failure| match failure {
                Failure::RequestSetup => Error::Terminal(failure),
                Failure::Connect => Error::Retryable(failure),
                _ => method.unconfirmed(failure),
            })?;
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Method {
    GetUpdates,
    AnswerCallbackQuery,
    SendMessage,
    SendPhoto,
    SendVideo,
}

impl Method {
    fn name(self) -> &'static str {
        match self {
            Self::GetUpdates => "getUpdates",
            Self::AnswerCallbackQuery => "answerCallbackQuery",
            Self::SendMessage => "sendMessage",
            Self::SendPhoto => "sendPhoto",
            Self::SendVideo => "sendVideo",
        }
    }

    fn unconfirmed(self, failure: Failure) -> Error {
        if self == Self::GetUpdates {
            Error::Retryable(failure)
        } else {
            Error::Ambiguous(failure)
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

#[derive(Deserialize)]
struct Envelope<T> {
    ok: bool,
    result: Option<T>,
    error_code: Option<u16>,
    parameters: Option<Object<ResponseParameters>>,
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
            408 | 500..=599 => return Err(method.unconfirmed(Failure::Rejected)),
            400..=499 => return Err(Error::Terminal(Failure::Rejected)),
            _ => {}
        }
    }
    Err(invalid())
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
mod tests {
    use std::{
        fs::{self, OpenOptions},
        io::{Cursor, Write},
        os::unix::fs::FileExt,
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use super::control::{PollSession, Step};
    use super::*;

    const CHAT: ChatId = ChatId(2001);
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
        let input = include_str!("../config.example.toml")
            .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
            .replace("delivery_routes = []", "delivery_routes = [2001]");
        let settings = Settings::parse(&input).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let client = BotClient {
            http: Box::new(FakeHttp {
                calls: calls.clone(),
                handle,
            }),
            video_max_bytes: settings.delivery().video_max_bytes,
            send_timeout: Duration::from_secs(settings.delivery().attempt_timeout_seconds.into()),
        };
        (client, calls)
    }

    fn response(status: u16, body: &'static str) -> HttpResponse {
        HttpResponse {
            status,
            body: Box::new(Cursor::new(body.as_bytes())),
        }
    }

    #[test]
    fn control_poll_rejects_the_whole_batch_when_one_wire_update_is_malformed() {
        let (mut client, calls) = mock(|method, body, timeout| {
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
        let (mut client, calls) = mock(move |method, body, _| {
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
}
