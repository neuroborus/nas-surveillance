use std::{
    sync::{
        Arc, Mutex, Weak,
        mpsc::{Receiver, SyncSender},
    },
    time::{Duration, Instant},
};

use crate::{
    delivery::Operation,
    orchestrator::{ControlOrigin, RouteId},
    service::{Control, ManualRead, POLL},
};

use super::{BotClient, Error, REQUESTER_CAPACITY, private_chat_id};
use crate::adapters::telegram::send_runtime;

#[derive(Default)]
pub(super) struct Lifetime(Mutex<Option<ManualRead>>);

impl Lifetime {
    pub(super) fn watch_media(&self, reader: ManualRead) {
        *self.0.lock().unwrap() = Some(reader);
    }

    pub(super) fn watches_media(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }

    fn live(&self) -> bool {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|reader| reader.retained_until().is_some())
    }
}

const RENEW: Duration = Duration::from_secs(4);
const TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct Activity {
    requester: ControlOrigin,
    // The request owns the strong reference through its first outbound response.
    pending: Weak<Lifetime>,
    next: Instant,
}

impl Activity {
    pub(super) fn start(
        lane: &SyncSender<Self>,
        requester: ControlOrigin,
    ) -> Option<Arc<Lifetime>> {
        let pending = Arc::new(Lifetime::default());
        lane.try_send(Self {
            requester,
            pending: Arc::downgrade(&pending),
            next: Instant::now(),
        })
        .ok()?;
        Some(pending)
    }

    pub(super) fn live(&self, authorized: impl FnOnce(ControlOrigin) -> bool) -> bool {
        pending_live(&self.pending) && authorized(self.requester)
    }
}

fn pending_live(pending: &Weak<Lifetime>) -> bool {
    pending.upgrade().is_some_and(|lifetime| lifetime.live())
}

#[derive(Default)]
struct Schedule {
    active: Vec<Activity>,
    retry_at: Option<Instant>,
    in_flight: Vec<RouteId>,
}

impl Schedule {
    fn tick(
        &mut self,
        queue: &Receiver<Activity>,
        clock: impl Fn() -> Instant,
        authorized: impl Fn(ControlOrigin) -> bool,
        send: impl FnOnce(&Activity) -> Option<Result<(), Error>>,
    ) {
        self.active.retain(|activity| activity.live(&authorized));
        self.active.extend(
            queue
                .try_iter()
                .take(REQUESTER_CAPACITY - self.active.len())
                .filter(|activity| activity.live(&authorized)),
        );
        let now = clock();
        if self.retry_at.is_some_and(|retry_at| now < retry_at) {
            return;
        }
        let Some(activity) = self
            .active
            .iter()
            .filter(|activity| {
                activity.next <= now
                    && activity
                        .requester
                        .route
                        .is_some_and(|route| !self.in_flight.contains(&route))
            })
            .min_by_key(|activity| activity.next)
        else {
            return;
        };
        let route = activity.requester.route;
        let result = send(activity);
        // One typing action refreshes the whole chat.
        for activity in &mut self.active {
            if activity.requester.route == route {
                activity.next = now + RENEW;
            }
        }
        if result.is_none() {
            self.in_flight.extend(route);
        }
        if let Some(result) = result {
            self.settle(clock(), result);
        }
    }

    fn settle(&mut self, now: Instant, result: Result<(), Error>) {
        if let Err(Error::RateLimited { retry_after }) = result {
            let deadline = now + retry_after;
            self.retry_at = Some(
                self.retry_at
                    .map_or(deadline, |previous| previous.max(deadline)),
            );
        }
    }
}

pub(super) fn run(control: &Control, client: &Arc<BotClient>, queue: &Receiver<Activity>) {
    let Ok(runtime) = send_runtime() else { return };
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let mut lane = Lane::default();
        while !control.is_shutting_down() {
            let control = control.clone();
            lane.tick(client, queue, Instant::now, move |requester| {
                !control.is_shutting_down() && control.authorize_requester(requester).is_ok()
            });
            tokio::time::sleep(POLL).await;
        }
    });
}

type Exchange = (RouteId, Result<(), Error>);

#[derive(Default)]
struct Lane {
    schedule: Schedule,
    exchanges: tokio::task::JoinSet<Exchange>,
}

impl Lane {
    fn tick(
        &mut self,
        client: &Arc<BotClient>,
        queue: &Receiver<Activity>,
        clock: impl Fn() -> Instant,
        authorized: impl Fn(ControlOrigin) -> bool + Clone + Send + Sync + 'static,
    ) {
        while let Some(completed) = self.exchanges.try_join_next() {
            let (route, result) = completed.expect("typing exchange task panicked");
            self.schedule.in_flight.retain(|&active| active != route);
            self.schedule.settle(clock(), result);
        }
        if self.exchanges.len() == REQUESTER_CAPACITY {
            return;
        }
        self.schedule.tick(queue, clock, &authorized, |activity| {
            let Some((route, chat)) = activity
                .requester
                .route
                .and_then(|route| Some((route, private_chat_id(route)?)))
            else {
                return Some(Err(Error::NotStarted));
            };
            let pending = activity.pending.clone();
            let requester = activity.requester;
            let authorized = authorized.clone();
            let client = client.clone();
            self.exchanges.spawn_local(async move {
                let operation = Operation::watching(Instant::now() + TIMEOUT, move || {
                    !pending_live(&pending) || !authorized(requester)
                });
                (route, client.send_typing(chat, &operation).await)
            });
            None
        });
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::Cell,
        sync::{atomic::Ordering, mpsc::sync_channel},
    };

    use crate::{
        adapters::telegram::{
            ChatId, Failure,
            tests::{async_response, mock_send, request_bytes},
        },
        orchestrator::ActorId,
    };

    use super::*;

    #[test]
    fn typing_renews_on_schedule_after_transport_failure_until_request_stops() {
        let start = Instant::now();
        let requester = ControlOrigin {
            actor: Some(ActorId(1001)),
            route: Some(RouteId(2001)),
        };
        let (lane, queue) = sync_channel(REQUESTER_CAPACITY);
        let (client, calls) = mock_send(|request| async move {
            assert_eq!(request.url().path(), "/botsynthetic/sendChatAction");
            let body: serde_json::Value =
                serde_json::from_slice(&request_bytes(request).await?).unwrap();
            assert_eq!(
                body,
                serde_json::json!({"chat_id": 2001, "action": "typing"})
            );
            Err(Failure::Connect)
        });
        let mut schedule = Schedule::default();
        let attempts = || calls.load(Ordering::Relaxed);
        let allowed = Cell::new(true);
        let send = |_: &Activity| {
            let operation = Operation::new(Instant::now() + TIMEOUT, None);
            Some(
                send_runtime()
                    .unwrap()
                    .block_on(client.send_typing(ChatId(2001), &operation)),
            )
        };
        let mut tick = |elapsed| {
            schedule.tick(&queue, || start + elapsed, |_| allowed.get(), send);
        };
        let pending = Activity::start(&lane, requester).unwrap();
        tick(Duration::from_secs(1));
        assert_eq!(attempts(), 1);
        tick(Duration::from_secs(4));
        assert_eq!(attempts(), 1);
        tick(Duration::from_secs(5));
        assert_eq!(attempts(), 2);

        drop(pending);
        tick(Duration::from_secs(9));
        assert_eq!(attempts(), 2);
        let _still_pending = Activity::start(&lane, requester).unwrap();
        tick(Duration::from_secs(10));
        assert_eq!(attempts(), 3);
        allowed.set(false);
        tick(Duration::from_secs(14));
        assert_eq!(attempts(), 3);
    }

    #[test]
    fn unrelated_chat_starts_and_renews_while_first_exchange_is_held() {
        let runtime = send_runtime().unwrap();
        tokio::task::LocalSet::new().block_on(&runtime, async {
            let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
            let (client, _) = mock_send(move |request| {
                let events = events.clone();
                async move {
                    let body: serde_json::Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    let chat = body["chat_id"].as_u64().unwrap();
                    events.send(chat).unwrap();
                    if chat == 2001 {
                        std::future::pending().await
                    } else {
                        Ok(async_response(200, r#"{"ok":true,"result":true}"#))
                    }
                }
            });
            let client = Arc::new(client);
            let (sender, queue) = sync_channel(REQUESTER_CAPACITY);
            let now = Instant::now();
            let start = |chat| {
                Activity::start(
                    &sender,
                    ControlOrigin {
                        actor: Some(ActorId(chat)),
                        route: Some(RouteId(chat)),
                    },
                )
                .unwrap()
            };
            let mut lane = Lane::default();
            let _first = start(2001);
            lane.tick(&client, &queue, || now + POLL, |_| true);
            assert_eq!(
                tokio::time::timeout(TIMEOUT / 2, observed.recv())
                    .await
                    .unwrap(),
                Some(2001)
            );
            let _second = start(2002);
            lane.tick(&client, &queue, || now + RENEW, |_| true);
            assert_eq!(
                tokio::time::timeout(TIMEOUT / 2, observed.recv())
                    .await
                    .unwrap(),
                Some(2002)
            );
            tokio::task::yield_now().await;
            lane.tick(&client, &queue, || now + RENEW * 2, |_| true);
            assert_eq!(
                tokio::time::timeout(TIMEOUT / 2, observed.recv())
                    .await
                    .unwrap(),
                Some(2002)
            );
            assert!(lane.schedule.in_flight.contains(&RouteId(2001)));
            assert!(observed.is_empty());
        });
    }

    #[test]
    fn typing_honors_rate_limit_for_other_pending_requests() {
        let (client, calls) = mock_send(|_| async {
            Ok(async_response(
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":8}}"#,
            ))
        });
        let (lane, queue) = sync_channel(REQUESTER_CAPACITY);
        let now = Instant::now();
        let _first = Activity::start(
            &lane,
            ControlOrigin {
                actor: Some(ActorId(1001)),
                route: Some(RouteId(2001)),
            },
        )
        .unwrap();
        let _second = Activity::start(
            &lane,
            ControlOrigin {
                actor: Some(ActorId(1002)),
                route: Some(RouteId(2002)),
            },
        )
        .unwrap();
        let mut schedule = Schedule::default();
        let mut tick = |elapsed| {
            schedule.tick(
                &queue,
                || now + Duration::from_secs(elapsed),
                |_| true,
                |activity| {
                    let operation = Operation::new(Instant::now() + TIMEOUT, None);
                    let chat = private_chat_id(activity.requester.route.unwrap()).unwrap();
                    Some(
                        send_runtime()
                            .unwrap()
                            .block_on(client.send_typing(chat, &operation)),
                    )
                },
            );
        };
        tick(1);
        tick(8);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        tick(9);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }
}
