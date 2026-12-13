//! Owns in-memory automatic route eligibility independently of HTTP and polling.

use std::{
    collections::HashSet,
    io, ptr,
    sync::{
        Arc, Condvar, Mutex, Weak,
        mpsc::{SyncSender, sync_channel},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use super::{
    BotClient, Error, Failure, private_chat_id,
    runtime::{run_worker, worker_failure},
};
use crate::{
    delivery::{DeliveryHandle, Operation},
    orchestrator::RouteId,
    service::{Control, runtime::RuntimeError},
    storage::PolicyObserver,
};

const START_INTERVAL: Duration = Duration::from_secs(1);
const REFRESH: Duration = Duration::from_secs(7 * 60);
const TTL: Duration = Duration::from_secs(15 * 60);
const MAX_BACKOFF: Duration = Duration::from_secs(5 * 60);

/// Proof of an exact allowlisted private chat from this client's hosted lookup.
pub struct PrivateChatProof {
    route: RouteId,
    client: Weak<Shared>,
}

impl PrivateChatProof {
    pub fn route(&self) -> RouteId {
        self.route
    }
}

/// Sanitized timing for an allowlisted, representable route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerificationStatus {
    pub expires_at: Option<Instant>,
    pub next_check: Option<Instant>,
    pub blocked: bool,
}

/// The library owner of automatic route verification. Dropping it revokes
/// eligibility before joining the timer and its single deadline-bound lookup.
pub struct DeliveryVerifier {
    verification: PrivateChatVerification,
    _observer: Arc<PolicyObserver>,
    threads: [(&'static str, Option<JoinHandle<()>>); 2],
}

impl DeliveryVerifier {
    pub fn start(client: Arc<BotClient>, delivery: DeliveryHandle) -> io::Result<Self> {
        Self::start_inner(client, Some(delivery), None)
    }

    pub(super) fn start_inner(
        client: Arc<BotClient>,
        delivery: Option<DeliveryHandle>,
        owner: Option<Control>,
    ) -> io::Result<Self> {
        let report = |kind| {
            if let Some(owner) = &owner {
                owner.fail_runtime(RuntimeError::Interface(io::Error::from(kind).into()));
            }
        };
        let verification = client.verification.clone();
        let observer: Arc<PolicyObserver> = {
            let verification = verification.clone();
            Arc::new(move |routes| verification.publish(routes))
        };
        {
            let mut state = verification.0.state.lock().unwrap();
            if state.started {
                report(io::ErrorKind::AlreadyExists);
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            state.started = true;
            state.delivery = delivery;
        }
        if !client.delivery_policy.observe_verification(&observer) {
            report(io::ErrorKind::AlreadyExists);
            verification.stop();
            return Err(io::ErrorKind::AlreadyExists.into());
        }

        let (send, receive) = sync_channel::<Lookup>(1);
        let lookup_owner = owner.clone();
        let worker = match thread::Builder::new()
            .name("telegram-private-lookup".into())
            .spawn(move || {
                run_worker(lookup_owner.as_ref(), "telegram-private-lookup", || {
                    while let Ok(lookup) = receive.recv() {
                        let verification = &client.verification;
                        if lookup_owner.as_ref().is_some_and(Control::is_shutting_down) {
                            break;
                        }
                        let result = if !verification.begin(lookup) {
                            Err(Error::NotStarted)
                        } else if let Some(owner) = &lookup_owner {
                            let owner = owner.clone();
                            let verification = verification.clone();
                            client.get_chat_cancellable(lookup.route, move || {
                                owner.is_shutting_down() || !verification.lookup_current(lookup)
                            })
                        } else {
                            client.get_chat(lookup.route)
                        };
                        if lookup_owner.as_ref().is_some_and(Control::is_shutting_down) {
                            break;
                        }
                        let finished = verification.now();
                        let Ok(mut state) = verification.0.state.lock() else {
                            break;
                        };
                        // Standalone verification can settle a lookup that began
                        // before the scheduler stopped.
                        if !state.stopped && (lookup_owner.is_none() || !state.delivery_stopped()) {
                            state.completion = Some((lookup, result, finished));
                            verification.0.changed.notify_one();
                        }
                    }
                })
            }) {
            Ok(worker) => worker,
            Err(error) => {
                report(error.kind());
                verification.stop();
                return Err(error);
            }
        };
        let timer = {
            let verification = verification.clone();
            let timer_owner = owner.clone();
            thread::Builder::new()
                .name("telegram-verification".into())
                .spawn(move || {
                    run_worker(timer_owner.as_ref(), "telegram-verification", || {
                        verification.run(send)
                    });
                })
        };
        match timer {
            Ok(timer) => Ok(Self {
                verification,
                _observer: observer,
                threads: [
                    ("telegram-verification", Some(timer)),
                    ("telegram-private-lookup", Some(worker)),
                ],
            }),
            Err(error) => {
                report(error.kind());
                verification.stop();
                if worker.join().is_err()
                    && let Some(owner) = &owner
                {
                    owner.record_cleanup(worker_failure("telegram-private-lookup"));
                }
                Err(error)
            }
        }
    }

    pub fn status(&self, route: RouteId) -> Option<VerificationStatus> {
        let mut state = self.verification.0.state.lock().ok()?;
        state.expire(self.verification.now());
        let entry = state.routes.iter().find(|entry| entry.id == route)?;
        let blocked = state.blocked.contains(&route.0);
        let next_check = entry
            .next_check
            .map(|at| state.next_start.map_or(at, |start| start.max(at)));
        Some(VerificationStatus {
            expires_at: entry.expires_at(),
            next_check,
            blocked,
        })
    }

    /// Withdraw eligibility immediately. Dropping the owner also joins the
    /// outstanding lookup, if any.
    pub fn stop(&self) {
        self.verification.stop();
    }

    pub(super) fn join(&mut self) -> Result<(), &'static str> {
        self.stop();
        let mut result = Ok(());
        for (name, worker) in &mut self.threads {
            if let Some(worker) = worker.take() {
                result = result.and(worker.join().map_err(|_| *name));
            }
        }
        result
    }
}

impl Drop for DeliveryVerifier {
    fn drop(&mut self) {
        let _ = self.join();
    }
}

/// One live proof's revocation guard. Renewal extends its deadline in place.
struct VerifiedDeliveryScope {
    expires_at: Instant,
    operations: Vec<Weak<Operation>>,
    identity: Arc<()>,
}

impl VerifiedDeliveryScope {
    fn bind(&mut self, operation: &Arc<Operation>) {
        self.operations.retain(|bound| bound.strong_count() > 0);
        self.operations.push(Arc::downgrade(operation));
    }

    fn permits(&self, operation: &Operation) -> bool {
        self.operations
            .iter()
            .any(|bound| ptr::eq(bound.as_ptr(), operation))
    }
}

impl Drop for VerifiedDeliveryScope {
    fn drop(&mut self) {
        for operation in self.operations.iter().filter_map(Weak::upgrade) {
            operation.cancel();
        }
    }
}

/// A selection made under one live proof. Holding it does not extend proof.
#[derive(Clone)]
pub(super) struct NoticeScope {
    pub(super) route: RouteId,
    identity: Weak<()>,
}

impl NoticeScope {
    fn matches(&self, scope: &VerifiedDeliveryScope) -> bool {
        ptr::eq(self.identity.as_ptr(), Arc::as_ptr(&scope.identity))
    }
}

#[derive(Clone)]
pub(super) struct PrivateChatVerification(Arc<Shared>);

struct Shared {
    state: Mutex<State>,
    changed: Condvar,
    clock: Box<dyn Fn() -> Instant + Send + Sync>,
}

impl Default for PrivateChatVerification {
    fn default() -> Self {
        Self::with_clock(Instant::now)
    }
}

#[derive(Default)]
struct State {
    started: bool,
    stopped: bool,
    routes: Vec<Route>,
    blocked: HashSet<u64>,
    generation: u64,
    in_flight: bool,
    next_start: Option<Instant>,
    completion: Option<(Lookup, Result<PrivateChatProof, Error>, Instant)>,
    delivery: Option<DeliveryHandle>,
}

struct Route {
    id: RouteId,
    generation: u64,
    next_check: Option<Instant>,
    failures: u32,
    scope: Option<VerifiedDeliveryScope>,
}

impl Route {
    fn expires_at(&self) -> Option<Instant> {
        self.scope.as_ref().map(|scope| scope.expires_at)
    }
}

#[derive(Clone, Copy)]
struct Lookup {
    route: RouteId,
    generation: u64,
}

impl State {
    fn wake_delivery(&self) {
        if let Some(delivery) = &self.delivery {
            delivery.wake();
        }
    }

    fn expire(&mut self, now: Instant) {
        let mut changed = false;
        for entry in &mut self.routes {
            if entry.expires_at().is_some_and(|at| at <= now) {
                entry.scope = None;
                changed = true;
            }
        }
        if changed {
            self.wake_delivery();
        }
    }

    fn next_lookup(&self) -> Option<(Instant, usize)> {
        if self.in_flight || self.delivery_stopped() {
            return None;
        }
        self.routes
            .iter()
            .enumerate()
            .filter_map(|(index, route)| Some((route.next_check?, index)))
            .min()
            .map(|(at, index)| (self.next_start.map_or(at, |start| start.max(at)), index))
    }

    fn delivery_stopped(&self) -> bool {
        self.delivery
            .as_ref()
            .is_some_and(DeliveryHandle::is_stopped)
    }

    fn matching(&self, lookup: Lookup) -> Option<usize> {
        self.routes
            .iter()
            .position(|entry| entry.id == lookup.route && entry.generation == lookup.generation)
    }

    fn block(&mut self, index: usize) {
        let entry = &mut self.routes[index];
        self.blocked.insert(entry.id.0);
        self.generation += 1;
        entry.generation = self.generation;
        entry.scope = None;
        entry.next_check = None;
        self.wake_delivery();
    }
}

impl PrivateChatVerification {
    pub(super) fn with_clock(clock: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        Self(Arc::new(Shared {
            state: Mutex::default(),
            changed: Condvar::new(),
            clock: Box::new(clock),
        }))
    }

    #[cfg(test)]
    pub(super) fn wake_clock(&self) {
        let _state = self
            .0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.0.changed.notify_one();
    }

    #[cfg(test)]
    pub(super) fn lookup_pending(&self) -> bool {
        self.0.state.lock().unwrap().in_flight
    }

    fn now(&self) -> Instant {
        (self.0.clock)()
    }

    pub(super) fn proof(&self, route: RouteId) -> PrivateChatProof {
        PrivateChatProof {
            route,
            client: Arc::downgrade(&self.0),
        }
    }

    fn publish(&self, routes: &[RouteId]) {
        let Ok(mut state) = self.0.state.lock() else {
            return;
        };
        if state.stopped {
            return;
        }
        state.generation += 1;
        let generation = state.generation;
        state.routes.retain(|entry| routes.contains(&entry.id));
        let now = self.now();
        for route in routes
            .iter()
            .copied()
            .filter(|&route| private_chat_id(route).is_some())
        {
            if !state.routes.iter().any(|entry| entry.id == route) {
                let next_check = (!state.blocked.contains(&route.0)).then_some(now);
                state.routes.push(Route {
                    id: route,
                    generation,
                    next_check,
                    failures: 0,
                    scope: None,
                });
            }
        }
        self.0.changed.notify_one();
    }

    fn begin(&self, lookup: Lookup) -> bool {
        let Ok(mut state) = self.0.state.lock() else {
            return false;
        };
        if state.stopped || state.delivery_stopped() || state.matching(lookup).is_none() {
            return false;
        }
        state.next_start = Some(self.now() + START_INTERVAL);
        true
    }

    fn lookup_current(&self, lookup: Lookup) -> bool {
        self.0.state.lock().is_ok_and(|state| {
            !state.stopped && !state.delivery_stopped() && state.matching(lookup).is_some()
        })
    }

    fn stop(&self) {
        // Only teardown recovers poisoned state, to revoke every surviving scope.
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.stopped = true;
        state.routes.clear();
        state.completion = None;
        state.wake_delivery();
        self.0.changed.notify_one();
    }

    fn run(&self, send: SyncSender<Lookup>) {
        let Ok(mut state) = self.0.state.lock() else {
            return;
        };
        while !state.stopped {
            let now = self.now();
            state.expire(now);
            if let Some((lookup, result, finished)) = state.completion.take() {
                self.complete(&mut state, lookup, result, finished, now);
            }
            if let Some((at, index)) = state.next_lookup()
                && at <= now
            {
                let route = &mut state.routes[index];
                let lookup = Lookup {
                    route: route.id,
                    generation: route.generation,
                };
                route.next_check = None;
                state.in_flight = true;
                if send.try_send(lookup).is_err() {
                    state.routes.clear();
                    state.stopped = true;
                    state.wake_delivery();
                }
                continue;
            }
            let next = state
                .routes
                .iter()
                .filter_map(Route::expires_at)
                .chain(state.next_lookup().map(|(at, _)| at))
                .min();
            let waited = match next {
                Some(at) => self
                    .0
                    .changed
                    .wait_timeout(state, at.saturating_duration_since(self.now()))
                    .ok()
                    .map(|(state, _)| state),
                None => self.0.changed.wait(state).ok(),
            };
            let Some(guard) = waited else {
                return;
            };
            state = guard;
        }
    }

    fn complete(
        &self,
        state: &mut State,
        lookup: Lookup,
        result: Result<PrivateChatProof, Error>,
        finished: Instant,
        now: Instant,
    ) {
        state.in_flight = false;
        let Some(index) = state.matching(lookup) else {
            return;
        };
        if matches!(result, Err(Error::Terminal(Failure::BotBlocked))) {
            state.block(index);
            return;
        }
        let entry = &mut state.routes[index];
        let mut eligibility_changed = false;
        match result {
            Ok(proof)
                if proof.route == lookup.route
                    && ptr::eq(proof.client.as_ptr(), Arc::as_ptr(&self.0)) =>
            {
                let expires_at = finished + TTL;
                if expires_at > now {
                    eligibility_changed = entry.scope.is_none();
                    entry
                        .scope
                        .get_or_insert_with(|| VerifiedDeliveryScope {
                            expires_at,
                            operations: Vec::new(),
                            identity: Arc::default(),
                        })
                        .expires_at = expires_at;
                }
                entry.failures = 0;
                entry.next_check = Some(finished + REFRESH);
            }
            Err(Error::Retryable(_)) => {
                let delay = START_INTERVAL * (1 << entry.failures.min(9));
                entry.failures = entry.failures.saturating_add(1);
                entry.next_check = Some(finished + delay.min(MAX_BACKOFF));
            }
            Err(Error::RateLimited { retry_after }) => {
                entry.next_check = Some(finished + retry_after);
            }
            _ => {
                eligibility_changed = entry.scope.take().is_some();
                entry.failures = 0;
                entry.next_check = Some(finished + MAX_BACKOFF);
            }
        }
        if eligibility_changed {
            state.wake_delivery();
        }
    }

    pub(super) fn routes(&self) -> Vec<RouteId> {
        let Ok(mut state) = self.0.state.lock() else {
            return Vec::new();
        };
        state.expire(self.now());
        state
            .routes
            .iter()
            .filter(|entry| entry.scope.is_some())
            .map(|entry| entry.id)
            .collect()
    }

    pub(super) fn contains(&self, route: RouteId) -> bool {
        let Ok(mut state) = self.0.state.lock() else {
            return false;
        };
        state.expire(self.now());
        state
            .routes
            .iter()
            .any(|entry| entry.id == route && entry.scope.is_some())
    }

    pub(super) fn notice_scopes(&self, routes: &[RouteId]) -> Vec<NoticeScope> {
        let Ok(mut state) = self.0.state.lock() else {
            return Vec::new();
        };
        state.expire(self.now());
        routes
            .iter()
            .filter_map(|&route| {
                let scope = scope_for(&mut state, route)?;
                Some(NoticeScope {
                    route,
                    identity: Arc::downgrade(&scope.identity),
                })
            })
            .collect()
    }

    pub(super) fn bind_notice(&self, selected: &NoticeScope, operation: &Arc<Operation>) -> bool {
        let Ok(mut state) = self.0.state.lock() else {
            return false;
        };
        state.expire(self.now());
        let Some(scope) =
            scope_for(&mut state, selected.route).filter(|scope| selected.matches(scope))
        else {
            return false;
        };
        scope.bind(operation);
        true
    }

    pub(super) fn notice_scope_current(&self, selected: &NoticeScope) -> bool {
        let Ok(mut state) = self.0.state.lock() else {
            return false;
        };
        state.expire(self.now());
        scope_for(&mut state, selected.route).is_some_and(|scope| selected.matches(scope))
    }

    pub(super) fn bind(&self, route: RouteId, operation: &Arc<Operation>) -> bool {
        let Ok(mut state) = self.0.state.lock() else {
            return false;
        };
        state.expire(self.now());
        let Some(scope) = scope_for(&mut state, route) else {
            return false;
        };
        scope.bind(operation);
        true
    }

    pub(super) fn is_bound(&self, route: RouteId, operation: &Operation) -> bool {
        let Ok(mut state) = self.0.state.lock() else {
            return false;
        };
        state.expire(self.now());
        scope_for(&mut state, route).is_some_and(|scope| scope.permits(operation))
    }

    pub(super) fn block(&self, route: RouteId, operation: &Operation) {
        let Ok(mut state) = self.0.state.lock() else {
            return;
        };
        state.expire(self.now());
        let Some(index) = state.routes.iter().position(|entry| {
            entry.id == route
                && entry
                    .scope
                    .as_ref()
                    .is_some_and(|scope| scope.permits(operation))
        }) else {
            return;
        };
        state.block(index);
        self.0.changed.notify_one();
    }
}

fn scope_for(state: &mut State, route: RouteId) -> Option<&mut VerifiedDeliveryScope> {
    state
        .routes
        .iter_mut()
        .find(|entry| entry.id == route)?
        .scope
        .as_mut()
}
